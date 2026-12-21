using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading.Channels;
using Sparc.Core;

namespace Sparc.Channels;

/// <summary>
/// Typed consumer end of a SPARC channel: decodes <typeparamref name="T"/> from
/// a role-typed consumer endpoint.
/// </summary>
/// <remarks>
/// <para>
/// The first asynchronous read starts a dedicated pump thread that blocks on the
/// endpoint and queues decoded messages into an in-process channel, so
/// <see cref="ReadAsync"/> and <see cref="ReadAllAsync"/> never block a
/// thread-pool thread. The pump completes the queue when the producer stops
/// (endpoint state <c>Stopped</c>/<c>Faulted</c>) or fails.
/// </para>
/// <para>
/// Decoded messages wait in a bounded in-process inbox
/// (<see cref="SparcChannelReaderOptions.InboxCapacity"/>). When the application
/// falls behind, the pump stops draining the ring, so the ring fills and the
/// producer is back-pressured instead of the consumer buffering without bound.
/// </para>
/// <para>
/// While only <see cref="TryRead"/> is used, no thread is started: it reads the
/// endpoint directly. <see cref="TryRead"/> is safe to call concurrently with
/// itself and with <see cref="ReadAsync"/>/<see cref="ReadAllAsync"/>; the
/// reader serializes direct reads and hands off to the pump exactly once, so
/// the endpoint never has two readers. Do not mix direct
/// <see cref="Endpoint"/> reads with this reader.
/// </para>
/// </remarks>
public sealed class SparcChannelReader<T> : IDisposable
{
    private static readonly TimeSpan DefaultIdleTimeout = TimeSpan.FromMilliseconds(250);

    private readonly IConsumerEndpoint _endpoint;
    private readonly ISparcCodec<T> _codec;
    private readonly Channel<T> _inbox;
    private readonly CancellationTokenSource _cancellation = new();
    private readonly TimeSpan _idleTimeout;
#if NET9_0_OR_GREATER
    private readonly System.Threading.Lock _directReadGate = new();
#else
    private readonly object _directReadGate = new();
#endif
    private Task? _pump;
    private int _pumpStarted;
    private int _disposed;

    internal SparcChannelReader(
        IConsumerEndpoint endpoint,
        ISparcCodec<T> codec,
        TimeSpan idleTimeout,
        int inboxCapacity = SparcChannelReaderOptions.DefaultInboxCapacity)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(inboxCapacity, 1);

        _endpoint = endpoint;
        _codec = codec;
        _idleTimeout = idleTimeout;
        _inbox = Channel.CreateBounded<T>(new BoundedChannelOptions(inboxCapacity)
        {
            SingleReader = false,
            SingleWriter = true,
            // When the application falls behind, the pump waits instead of
            // buffering without bound: the ring fills and the producer is
            // back-pressured.
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    /// <summary>The underlying role-typed endpoint (for states and diagnostics).</summary>
    public IConsumerEndpoint Endpoint => _endpoint;

    /// <summary>Region name.</summary>
    public string Name => _endpoint.Name;

    /// <summary>
    /// Creates the region if needed, claims the consumer role and returns the
    /// reader.
    /// </summary>
    /// <param name="factory">Transport that creates or opens the region.</param>
    /// <param name="name">Region name both processes share.</param>
    /// <param name="codec">Message codec.</param>
    /// <param name="capacity">Slots to request when this process creates the region.</param>
    /// <param name="slotSize">
    /// Bytes per slot to request when this process creates the region; 0 derives
    /// it from <see cref="ISparcCodec{T}.MaxSize"/>.
    /// </param>
    /// <param name="options">Open timeout, existing-region policy, takeover.</param>
    /// <param name="idleTimeout">
    /// How long the pump waits on an empty ring before re-checking the producer
    /// state; lower values end <see cref="ReadAllAsync"/> sooner after the
    /// producer stops.
    /// </param>
    /// <param name="cancellationToken">Bounds the role-claim retry loop.</param>
    public static SparcChannelReader<T> Open(
        IIpcMemoryRegionFactory factory,
        string name,
        ISparcCodec<T> codec,
        int capacity = SparcRing.DefaultCapacity,
        int slotSize = 0,
        SharedRingBufferOptions? options = null,
        TimeSpan? idleTimeout = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(codec);
        return Open(
            factory,
            name,
            codec,
            new SparcChannelReaderOptions
            {
                Capacity = capacity,
                SlotSize = slotSize,
                RingOptions = options,
                IdleTimeout = idleTimeout,
            },
            cancellationToken);
    }

    /// <summary>
    /// Creates the region if needed, claims the consumer role and returns the
    /// reader, with an explicit inbox bound and ring options.
    /// </summary>
    /// <param name="factory">Transport that creates or opens the region.</param>
    /// <param name="name">Region name both processes share.</param>
    /// <param name="codec">Message codec.</param>
    /// <param name="options">Geometry, addressing and inbox bound.</param>
    /// <param name="cancellationToken">Bounds the role-claim retry loop.</param>
    public static SparcChannelReader<T> Open(
        IIpcMemoryRegionFactory factory,
        string name,
        ISparcCodec<T> codec,
        SparcChannelReaderOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(codec);
        ArgumentNullException.ThrowIfNull(options);

        TimeSpan effectiveIdleTimeout = options.IdleTimeout ?? DefaultIdleTimeout;
        if (effectiveIdleTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options), effectiveIdleTimeout, "The idle timeout must be positive.");
        }

        if (options.InboxCapacity < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options), options.InboxCapacity, "InboxCapacity must be at least 1.");
        }

        IConsumerEndpoint endpoint = SparcRing.OpenConsumer(
            factory,
            name,
            options.Capacity,
            SparcChannelWriter<T>.ResolveSlotSize(codec, options.SlotSize),
            options.RingOptions,
            cancellationToken);
        try
        {
            return new SparcChannelReader<T>(
                endpoint, codec, effectiveIdleTimeout, options.InboxCapacity);
        }
        catch
        {
            endpoint.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Attempts to decode one message without waiting. Returns false when
    /// nothing is available. Does not start the pump thread.
    /// </summary>
    public bool TryRead([MaybeNullWhen(false)] out T item)
    {
        ThrowIfDisposed();

        if (Volatile.Read(ref _pumpStarted) is not 0)
        {
            return TryReadInbox(out item);
        }

        // The gate serializes concurrent TryRead calls and excludes EnsurePump,
        // so the endpoint keeps exactly one reader at a time even when callers
        // race the first async read.
        lock (_directReadGate)
        {
            ThrowIfDisposed(); // Dispose may have unmapped the endpoint while we waited.

            if (Volatile.Read(ref _pumpStarted) is not 0) // pump started while we waited
            {
                return TryReadInbox(out item);
            }

            if (_endpoint.TryBeginRead(out ReadLease lease))
            {
                using (lease)
                {
                    item = DecodeOrThrow(lease, stopsStream: false);
                    return true;
                }
            }
        }

        item = default;
        return false;
    }

    /// <summary>
    /// Reads the pump's inbox, surfacing a stored pump failure instead of
    /// reporting a faulted channel as merely empty.
    /// </summary>
    private bool TryReadInbox([MaybeNullWhen(false)] out T item)
    {
        if (_inbox.Reader.TryRead(out item))
        {
            return true;
        }

        if (_inbox.Reader.Completion.IsFaulted)
        {
            _inbox.Reader.Completion.GetAwaiter().GetResult(); // rethrows the stored failure
        }

        return false;
    }

    /// <summary>Waits for the next message; throws when the producer stops first.</summary>
    public async ValueTask<T> ReadAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();

        if (TryRead(out T? item))
        {
            return item;
        }

        EnsurePump();
        try
        {
            return await _inbox.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException exception) when (exception.InnerException is SparcException)
        {
            // ChannelClosedException would wrap the decode failure; surface the
            // same SparcException the direct TryRead path throws, preserving the
            // stack trace from the pump.
            ExceptionDispatchInfo.Capture(exception.InnerException).Throw();
            throw;
        }
    }

    /// <summary>Completes when a message is available or returns false when the channel completed.</summary>
    public async ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        EnsurePump();
        return await _inbox.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Streams messages until the producer stops and the ring is drained, the
    /// caller cancels, or the pump fails.
    /// </summary>
    public async IAsyncEnumerable<T> ReadAllAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        EnsurePump();

        while (await _inbox.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
        {
            while (_inbox.Reader.TryRead(out T? item))
            {
                yield return item;
            }
        }
    }

    /// <summary>
    /// Stops the pump, waits for it to leave the region, and disposes the
    /// endpoint. Waiting matters: unmapping the region under a pump that is
    /// inside <c>Read</c> or <c>Decode</c> is an access violation, not an
    /// <see cref="ObjectDisposedException"/>.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) is not 0)
        {
            return;
        }

        _cancellation.Cancel();
        _inbox.Writer.TryComplete();

        Task? pump;
        lock (_directReadGate)
        {
            pump = _pump; // EnsurePump installs the task under this gate.
        }

        if (pump is not null)
        {
            try
            {
                // No bound: a codec that never returns already hangs the reader;
                // returning early would trade that hang for an unmapped-memory
                // fault.
                pump.GetAwaiter().GetResult();
            }
            catch (Exception)
            {
                // PumpLoop reports failures through the inbox; disposal is not
                // the place to rethrow them.
            }
        }

        lock (_directReadGate)
        {
            // Serializes with a direct TryRead that captured the endpoint before
            // _disposed was set.
            _endpoint.Dispose();
        }

        _cancellation.Dispose();
    }

    private void EnsurePump()
    {
        ThrowIfDisposed();

        if (Volatile.Read(ref _pumpStarted) is not 0)
        {
            return;
        }

        // Starting under the gate guarantees no in-flight direct read overlaps
        // the pump: once _pumpStarted is visible, every reader takes the inbox.
        lock (_directReadGate)
        {
            ThrowIfDisposed(); // Dispose may have won the gate while we waited.
            if (Interlocked.CompareExchange(ref _pumpStarted, 1, 0) is 0)
            {
                _pump = Task.Factory.StartNew(
                    PumpLoop,
                    _cancellation.Token,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default);
            }
        }
    }

    private void PumpLoop()
    {
        try
        {
            while (!_cancellation.IsCancellationRequested)
            {
                ReadLease lease;
                try
                {
                    lease = _endpoint.Read(_idleTimeout, _cancellation.Token);
                }
                catch (RingBufferTimeoutException)
                {
                    if (_endpoint.ProducerState is RingBufferEndpointState.Stopped or RingBufferEndpointState.Faulted)
                    {
                        // Messages committed before the producer's stop store are
                        // still in the ring: observing Stopped/Faulted with acquire
                        // semantics covers every prior publish. Exit without
                        // draining would drop them.
                        DrainAfterProducerStop();
                        break;
                    }

                    continue;
                }
                catch (ObjectDisposedException)
                {
                    // Disposal racing the pump: complete cleanly so awaiters do
                    // not see a spurious channel error.
                    break;
                }

                using (lease)
                {
                    WriteToInbox(DecodeOrThrow(lease, stopsStream: true));
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Disposal or host shutdown.
        }
        catch (Exception exception)
        {
            _inbox.Writer.TryComplete(exception);
            return;
        }

        _inbox.Writer.TryComplete();
    }

    private void DrainAfterProducerStop()
    {
        while (true)
        {
            ReadLease lease;
            try
            {
                if (!_endpoint.TryBeginRead(out lease))
                {
                    return;
                }
            }
            catch (ObjectDisposedException)
            {
                return; // Disposal raced the drain; the inbox is already completed.
            }

            using (lease)
            {
                WriteToInbox(DecodeOrThrow(lease, stopsStream: true));
            }
        }
    }

    /// <summary>
    /// Decodes one lease, turning a codec failure into an error that names the
    /// channel, the slot's type tag and the sequence of the dropped message.
    /// The lease has already advanced <c>head</c> when the caller sees the
    /// wrapped exception, so the message is not retried.
    /// </summary>
    private T DecodeOrThrow(in ReadLease lease, bool stopsStream)
    {
        try
        {
            return _codec.Decode(lease.Payload);
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            // HeadSequence still points at this lease's slot: the lease advances
            // it only when disposed.
            string outcome = stopsStream
                ? "the message was dropped and the reader stopped."
                : "the message was dropped.";
            throw new SparcException(
                string.Create(CultureInfo.InvariantCulture, $"Channel '{Name}' could not decode a message with type {lease.Type} ") +
                string.Create(CultureInfo.InvariantCulture, $"at sequence {_endpoint.HeadSequence} ({lease.Length} bytes); {outcome}"),
                exception);
        }
    }

    private void WriteToInbox(T item)
    {
        // Fast path: no Task allocation per message when the inbox has room.
        if (_inbox.Writer.TryWrite(item))
        {
            return;
        }

        // FullMode.Wait: park the pump until the application drains a slot or
        // the reader is disposed; this is what back-pressures the ring. AsTask
        // is required: the backing ValueTask cannot be blocked on while pending.
        _inbox.Writer.WriteAsync(item, _cancellation.Token).AsTask().GetAwaiter().GetResult();
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) is not 0, this);
    }
}
