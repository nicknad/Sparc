using System.Globalization;
using Sparc.WindowsMemoryMapped;
using Sparc.Core;

namespace Sparc.ConcurrencyTests;

public class SpscArrayConcurrencyTests(ITestOutputHelper output)
{
    private const long Total = 10_000_000;
    private static readonly TimeSpan Timeout = TimeSpan.FromMinutes(2);

    [Fact]
    public void TenMillionMessagesArriveInOrder()
    {
        SpscRingBuffer buffer = new(1024, 256);

        TransferRunner.Result result = TransferRunner.Run(
            new SpscTransferRing(buffer), new SpscTransferRing(buffer), Total, payloadSize: 64, Timeout);

        output.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"array: {result.Consumed:N0} messages in {result.Elapsed.TotalSeconds:F3}s " +
            $"= {result.MessagesPerSecond:N0} msg/s"));

        Assert.Equal(Total, result.Produced);
        Assert.Equal(Total, result.Consumed);
    }

    [Fact]
    public void TinyCapacityTortureTest()
    {
        SpscRingBuffer buffer = new(2, 32);

        TransferRunner.Result result = TransferRunner.Run(
            new SpscTransferRing(buffer), new SpscTransferRing(buffer),
            total: 1_000_000, payloadSize: 24, TimeSpan.FromMinutes(2));

        output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"tiny capacity: {result.Consumed:N0} messages in {result.Elapsed.TotalSeconds:F3}s"));
        Assert.Equal(1_000_000, result.Consumed);
    }

    [Fact]
    public void SteadyStateDoesNotAllocate()
    {
        SpscRingBuffer buffer = new(1024, 256);
        byte[] payload = new byte[64];
        byte[] destination = new byte[buffer.MaxPayloadSize];

        // Warm up JIT and steady state.
        for (int i = 0; i < 100_000; i++)
        {
            buffer.TryWrite(1, payload);
            buffer.TryRead(destination, out _, out _);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 1_000_000; i++)
        {
            buffer.TryWrite(1, payload);
            buffer.TryRead(destination, out _, out _);
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"allocated bytes for 1,000,000 write+read pairs: {allocated}"));
        Assert.True(allocated < 4096, string.Create(CultureInfo.InvariantCulture, $"Expected near-zero allocations, saw {allocated} bytes."));
    }
}

public class SharedRingBufferConcurrencyTests(ITestOutputHelper output)
{
    private static readonly TimeSpan Timeout = TimeSpan.FromMinutes(2);

    [Theory]
    [InlineData(10_000_000L, false)]
    [InlineData(1_000_000L, true)]
    public void MessagesStayOrderedAcrossTwoMappings(long messages, bool secured)
    {
        if (!OperatingSystem.IsWindows())
        {
            Assert.Skip("Named memory-mapped files and section DACLs are Windows-only.");
        }

        string name = (secured ? "spsc-secured-concurrency-" : "spsc-concurrency-")
            + Guid.NewGuid().ToString("N");
        WindowsNamedMemoryMappedRegionFactory factory = new();

        SharedRingBufferOptions? producerOptions = secured
            ? new SharedRingBufferOptions { Security = WindowsSectionSecurity.CurrentUserOnly }
            : null;

        using SharedRingBuffer producerView = producerOptions is null
            ? SharedRingBuffer.OpenOrCreate(factory, name, 1024, 256)
            : SharedRingBuffer.OpenOrCreate(factory, name, 1024, 256, producerOptions);
        using SharedRingBuffer consumerView = SharedRingBuffer.OpenOrCreate(factory, name, 1024, 256);

        producerView.Connect(RingBufferEndpointRole.Producer, cancellationToken: TestContext.Current.CancellationToken);
        consumerView.Connect(RingBufferEndpointRole.Consumer, cancellationToken: TestContext.Current.CancellationToken);

        TransferRunner.Result result = TransferRunner.Run(
            new SharedTransferRing(producerView), new SharedTransferRing(consumerView),
            messages, payloadSize: 64, Timeout);

        output.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"{(secured ? "secured shared memory" : "shared memory")}: {result.Consumed:N0} messages in {result.Elapsed.TotalSeconds:F3}s " +
            $"= {result.MessagesPerSecond:N0} msg/s"));

        Assert.Equal(messages, result.Consumed);
        Assert.Equal(messages, producerView.TailSequence);
        Assert.Equal(messages, consumerView.HeadSequence);
    }
}
