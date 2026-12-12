using Sparc.Core;

namespace Sparc.Channels;

/// <summary>Options for opening a <see cref="SparcChannelReader{T}"/>.</summary>
public sealed class SparcChannelReaderOptions
{
    /// <summary>
    /// Default number of decoded messages buffered ahead of the application
    /// (see <see cref="InboxCapacity"/>).
    /// </summary>
    public const int DefaultInboxCapacity = 1024;

    /// <summary>Slots to request when this process creates the region.</summary>
    public int Capacity { get; init; } = SparcRing.DefaultCapacity;

    /// <summary>
    /// Bytes per slot to request when this process creates the region; 0
    /// derives it from <see cref="ISparcCodec{T}.MaxSize"/>.
    /// </summary>
    public int SlotSize { get; init; }

    /// <summary>Open timeout, existing-region policy, takeover.</summary>
    public SharedRingBufferOptions? RingOptions { get; init; }

    /// <summary>
    /// How long the pump waits on an empty ring before re-checking the producer
    /// state; lower values end <see cref="SparcChannelReader{T}.ReadAllAsync"/>
    /// sooner after the producer stops.
    /// </summary>
    public TimeSpan? IdleTimeout { get; init; }

    /// <summary>
    /// Maximum decoded messages buffered ahead of the application. When the
    /// inbox is full the pump stops draining the ring, so the ring fills and the
    /// producer is back-pressured instead of the process buffering without
    /// bound. Must be positive.
    /// </summary>
    public int InboxCapacity { get; init; } = DefaultInboxCapacity;
}
