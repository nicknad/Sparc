namespace Sparc.Channels;

/// <summary>
/// Serializes <typeparamref name="T"/> to and from the channel's payload bytes.
/// Implementations must be stateless and safe to call from one producer thread
/// and one consumer thread at the same time.
/// </summary>
public interface ISparcCodec<T>
{
    /// <summary>
    /// Upper bound in bytes of one encoded message. The channel derives its
    /// slot size from this when no explicit size is given.
    /// </summary>
    int MaxSize { get; }

    /// <summary>
    /// Encodes <paramref name="item"/> into <paramref name="destination"/>
    /// (length is at least <see cref="MaxSize"/>) and returns the bytes written.
    /// </summary>
    int Encode(T item, Span<byte> destination);

    /// <summary>
    /// Decodes one message from the bytes carried by a slot. A throw drops the
    /// message being read and ends the reader's stream with a
    /// <see cref="SparcException"/> naming the channel, the type tag and the
    /// sequence of the dropped message; the message is not retried.
    /// </summary>
    T Decode(ReadOnlySpan<byte> source);
}
