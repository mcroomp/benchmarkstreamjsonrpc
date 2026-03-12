namespace StreamJsonRpcBenchmark.Transport;

public enum TransportKind
{
    NamedPipe,

    /// <summary>
    /// SharedMemory NuGet CircularBuffer-based transport (legacy, kept for comparison).
    /// Uses Task.Run per read/write and 250 ms polling.
    /// </summary>
    SharedMemory,

    /// <summary>
    /// Custom SPSC ring buffer in Windows named shared memory.
    /// Bypasses MultiplexingStream; feeds LengthHeaderMessageHandler(IDuplexPipe) directly.
    /// Write path: zero-copy (serializer writes into shared memory via SpscRingPipeWriter).
    /// Read  path: one memcpy via a spin-wait pump thread.
    /// Limitation: Stream/PipeReader RPC parameters are not supported (no MultiplexingStream).
    /// </summary>
    SharedMemoryDirect,

    /// <summary>
    /// Custom SPSC ring buffer + MultiplexingStream.
    /// Identical transport layer to SharedMemoryDirect but wraps the IDuplexPipe as a Stream
    /// so MultiplexingStream can multiplex sub-channels over it, enabling Stream/PipeReader
    /// RPC parameters and the seeded-channel benchmark.
    /// </summary>
    SharedMemoryMux,
}
