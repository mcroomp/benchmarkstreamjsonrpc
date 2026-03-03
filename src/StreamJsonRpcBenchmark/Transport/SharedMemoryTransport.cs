using Nerdbank.Streams;
using SharedMemory;

namespace StreamJsonRpcBenchmark.Transport;

public static class SharedMemoryTransport
{
    // 64 KB per node, 64 nodes per direction → 4 MB ring buffer per direction.
    // Node size must comfortably exceed the largest single MultiplexingStream frame
    // (typically ≤ 64 KB). Increase if you see write-stalls on the 1 MB stream test.
    private const int NodeCount = 64;
    private const int NodeBufferSize = 64 * 1024; // bytes per node (excluding our 4-byte header)

    // Actual node size passed to CircularBuffer = data capacity + 4-byte length header
    private const int ActualNodeSize = NodeBufferSize + 4;

    /// <summary>Called in the server process. Creates the two ring buffers and signals readiness.</summary>
    public static Stream CreateServerStream(string name)
    {
        // server reads from c2s, writes to s2c
        var c2s = new CircularBuffer(name + "_c2s", NodeCount, ActualNodeSize);
        var s2c = new CircularBuffer(name + "_s2c", NodeCount, ActualNodeSize);

        Console.Error.WriteLine("ready");
        Console.Error.Flush();

        return FullDuplexStream.Splice(
            new CircularBufferStream(c2s, isReader: true),
            new CircularBufferStream(s2c, isReader: false));
    }

    /// <summary>Called in the client process. Waits for the server ready signal, then opens the buffers.</summary>
    public static async Task<Stream> ConnectClientAsync(
        string name, System.Diagnostics.Process serverProcess, CancellationToken ct = default)
    {
        await serverProcess.StandardError.ReadLineAsync(ct);

        // client writes to c2s, reads from s2c
        var c2s = new CircularBuffer(name + "_c2s");
        var s2c = new CircularBuffer(name + "_s2c");

        return FullDuplexStream.Splice(
            new CircularBufferStream(s2c, isReader: true),
            new CircularBufferStream(c2s, isReader: false));
    }
}
