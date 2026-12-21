using System.Diagnostics;
using System.Globalization;
using Sparc.Core;

namespace Sparc.Channels;

/// <summary>
/// Typed producer end of a SPARC channel: encodes <typeparamref name="T"/> and
/// publishes it through a role-typed producer endpoint.
/// </summary>
/// <remarks>
/// Exactly one thread may write to one writer at a time (the endpoint contract).
/// <see cref="WriteAsync"/> waits for space without blocking a thread; the
/// publish itself is a bounded-memory, allocation-free encode directly into the
/// reserved slot.
/// </remarks>
public sealed class SparcChannelWriter<T> : IDisposable
{
    /// <summary>Type tag stored with every message written by this writer.</summary>
    public const int DefaultMessageType = 1;

    /// <summary>
    /// How long <see cref="WriteAsync(T, CancellationToken)"/> waits on a full
    /// ring before throwing <see cref="RingBufferTimeoutException"/>. Pass
    /// <see cref="Timeout.InfiniteTimeSpan"/> to the overload to wait forever.
    /// </summary>
    public static TimeSpan DefaultFullTimeout => TimeSpan.FromSeconds(30);

    private readonly IProducerEndpoint _endpoint;
    private readonly ISparcCodec<T> _codec;
    private int _disposed;

    private SparcChannelWriter(IProducerEndpoint endpoint, ISparcCodec<T> codec)
    {
        if (endpoint.MaxPayloadSize < codec.MaxSize)
        {
            throw new ArgumentException(
                string.Create(CultureInfo.InvariantCulture, $"Slot payload of {endpoint.MaxPayloadSize} bytes cannot hold the codec maximum of {codec.MaxSize} bytes."),
                nameof(codec));
        }

        _endpoint = endpoint;
        _codec = codec;
    }

    /// <summary>The underlying role-typed endpoint (for states, leases and diagnostics).</summary>
    public IProducerEndpoint Endpoint => _endpoint;

    /// <summary>Region name.</summary>
    public string Name => _endpoint.Name;

    /// <summary>
    /// Creates the region if needed, claims the producer role and returns the
    /// writer.
    /// </summary>
    /// <param name="factory">Transport that creates or opens the region.</param>
    /// <param name="name">Region name both processes share.</param>
    /// <param name="codec">Message codec.</param>
    /// <param name="capacity">Number of slots; must be a power of two.</param>
    /// <param name="slotSize">
    /// Bytes per slot; 0 derives a cache-line-rounded size from
    /// <see cref="ISparcCodec{T}.MaxSize"/>.
    /// </param>
    /// <param name="options">Open timeout, existing-region policy, takeover.</param>
    /// <param name="cancellationToken">Bounds the role-claim retry loop.</param>
    public static SparcChannelWriter<T> Open(
        IIpcMemoryRegionFactory factory,
        string name,
        ISparcCodec<T> codec,
        int capacity = SparcRing.DefaultCapacity,
        int slotSize = 0,
        SharedRingBufferOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(codec);

        IProducerEndpoint endpoint = SparcRing.OpenProducer(
            factory, name, capacity, ResolveSlotSize(codec, slotSize), options, cancellationToken);
        try
        {
            return new SparcChannelWriter<T>(endpoint, codec);
        }
        catch
        {
            endpoint.Dispose();
            throw;
        }
    }

    /// <summary>Encodes and publishes one message; false when the ring is full.</summary>
    public bool TryWrite(T item)
    {
        ThrowIfDisposed();

        // Reserve first so the codec encodes straight into the slot: no scratch,
        // one copy, and a full ring never pays for an encode that is discarded.
        if (!_endpoint.TryReserveWrite(DefaultMessageType, out Span<byte> payload))
        {
            return false;
        }

        int length;
        try
        {
            length = _codec.Encode(item, payload);
        }
        catch
        {
            // A throwing codec must not leave the reservation pending.
            _endpoint.AbandonWrite();
            throw;
        }

        _endpoint.CommitWrite(length);
        return true;
    }

    /// <summary>
    /// Waits for space and publishes one message, throwing
    /// <see cref="RingBufferTimeoutException"/> when the ring stays full for
    /// <see cref="DefaultFullTimeout"/> and <see cref="InvalidOperationException"/>
    /// when the consumer has stopped.
    /// </summary>
    public ValueTask WriteAsync(T item, CancellationToken cancellationToken = default) =>
        WriteWithFullTimeoutAsync(item, DefaultFullTimeout, cancellationToken);

    /// <summary>
    /// Waits for space and publishes one message, throwing
    /// <see cref="RingBufferTimeoutException"/> when the ring stays full for
    /// <paramref name="fullTimeout"/> and <see cref="InvalidOperationException"/>
    /// when the consumer has stopped. Pass
    /// <see cref="Timeout.InfiniteTimeSpan"/> to wait forever (cancel through
    /// <paramref name="cancellationToken"/>).
    /// </summary>
    public async ValueTask WriteWithFullTimeoutAsync(
        T item, TimeSpan fullTimeout, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (fullTimeout < TimeSpan.Zero && fullTimeout != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(
                nameof(fullTimeout), fullTimeout,
                "Full timeout must be non-negative or Timeout.InfiniteTimeSpan.");
        }

        long startTimestamp = Stopwatch.GetTimestamp();
        while (!TryWrite(item))
        {
            if (!await WaitForSpaceAsync(startTimestamp, fullTimeout, cancellationToken).ConfigureAwait(false))
            {
                throw new InvalidOperationException(
                    $"Channel '{Name}' consumer is gone; the message cannot be published.");
            }
        }
    }

    /// <summary>
    /// Completes when the ring has space or returns false when the consumer has
    /// stopped.
    /// </summary>
    public ValueTask<bool> WaitToWriteAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        return WaitForSpaceAsync(
            Stopwatch.GetTimestamp(), Timeout.InfiniteTimeSpan, cancellationToken);
    }

    /// <summary>
    /// Polls for space, giving up after <paramref name="fullTimeout"/> from
    /// <paramref name="startTimestamp"/> (infinite waits forever).
    /// </summary>
    private async ValueTask<bool> WaitForSpaceAsync(
        long startTimestamp, TimeSpan fullTimeout, CancellationToken cancellationToken)
    {
        bool infinite = fullTimeout == Timeout.InfiniteTimeSpan;

        // Fast path: let a draining consumer free a slot across a few yields
        // before paying the ~1 ms Task.Delay timer, which otherwise dominates
        // short-lived backpressure.
        for (int i = 0; i < 32 && _endpoint.Count >= _endpoint.Capacity; i++)
        {
            if (_endpoint.ConsumerState is RingBufferEndpointState.Stopped or RingBufferEndpointState.Faulted)
            {
                return false;
            }

            if (!infinite && Stopwatch.GetElapsedTime(startTimestamp) >= fullTimeout)
            {
                throw FullTimeoutError(fullTimeout);
            }

            await Task.Yield();
        }

        while (_endpoint.Count >= _endpoint.Capacity)
        {
            if (_endpoint.ConsumerState is RingBufferEndpointState.Stopped or RingBufferEndpointState.Faulted)
            {
                return false;
            }

            if (!infinite && Stopwatch.GetElapsedTime(startTimestamp) >= fullTimeout)
            {
                throw FullTimeoutError(fullTimeout);
            }

            await Task.Delay(1, cancellationToken).ConfigureAwait(false);
        }

        return true;
    }

    private RingBufferTimeoutException FullTimeoutError(TimeSpan fullTimeout) =>
        new(string.Create(CultureInfo.InvariantCulture, $"Channel '{Name}' stayed full for {fullTimeout.TotalSeconds:F1}s ") +
            $"(consumer state={_endpoint.ConsumerState}); the message was not published " +
            "because the peer is not consuming messages.");

    /// <summary>Disposes the endpoint, which publishes the graceful stop to the consumer.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) is 0)
        {
            _endpoint.Dispose();
        }
    }

    internal static int ResolveSlotSize(ISparcCodec<T> codec, int slotSize)
    {
        if (slotSize > 0)
        {
            return slotSize;
        }

        return RingBufferLayout.RoundSlotSizeToCacheLine(
            codec.MaxSize + RingBufferLayout.MessageHeaderSize);
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) is not 0, this);
    }
}
