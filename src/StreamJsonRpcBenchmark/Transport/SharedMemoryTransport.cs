using System.IO.Pipelines;
using Nerdbank.Streams;
using SharedMemory;

namespace StreamJsonRpcBenchmark.Transport;

public static class SharedMemoryTransport
{
    // ── Legacy (SharedMemory NuGet) stream-based transport ───────────────────
    //
    // Kept for benchmark comparison.  Uses CircularBuffer ring nodes with a
    // 250 ms poll timeout and Task.Run per read/write call.

    private const int NodeCount      = 512;
    private const int NodeBufferSize = 64 * 1024;
    private const int ActualNodeSize = NodeBufferSize + 4;

    /// <summary>Server side: creates two ring buffers and signals readiness.</summary>
    public static Stream CreateServerStream(string name)
    {
        var c2s = new CircularBuffer(name + "_c2s", NodeCount, ActualNodeSize);
        var s2c = new CircularBuffer(name + "_s2c", NodeCount, ActualNodeSize);

        Console.Error.WriteLine("ready");
        Console.Error.Flush();

        return FullDuplexStream.Splice(
            new CircularBufferStream(c2s, isReader: true),
            new CircularBufferStream(s2c, isReader: false));
    }

    /// <summary>Client side: waits for the server ready signal then opens the buffers.</summary>
    public static async Task<Stream> ConnectClientAsync(
        string name, System.Diagnostics.Process serverProcess, CancellationToken ct = default)
    {
        await serverProcess.StandardError.ReadLineAsync(ct);

        var c2s = new CircularBuffer(name + "_c2s");
        var s2c = new CircularBuffer(name + "_s2c");

        return FullDuplexStream.Splice(
            new CircularBufferStream(s2c, isReader: true),
            new CircularBufferStream(c2s, isReader: false));
    }

    // ── Direct IDuplexPipe transport (SpscSharedMemory + SpscDuplexPipe) ──────
    //
    // Plugs directly into LengthHeaderMessageHandler(IDuplexPipe, formatter),
    // bypassing MultiplexingStream.
    //
    // Write path: zero-copy — the formatter writes serialized bytes directly
    //             into the shared-memory ring buffer via SpscRingPipeWriter.
    // Read  path: one memcpy — a dedicated pump thread reads from the ring
    //             buffer into a System.IO.Pipelines.Pipe with spin-wait.
    //
    // Naming convention:
    //   <name>_c2s_data  – client-to-server ring buffer
    //   <name>_s2c_data  – server-to-client ring buffer
    //   <name>_c2s_evt   – AutoReset event (created by the _data constructor)
    //   <name>_s2c_evt   – same

    /// <summary>
    /// Server side: creates both ring buffers and signals readiness via stderr.
    /// Returns an <see cref="IDuplexPipe"/> that is also <see cref="IDisposable"/>;
    /// cast to <see cref="IDisposable"/> when tearing down.
    /// </summary>
    public static IDuplexPipe CreateServerDuplexPipe(string name)
    {
        // Server reads from c2s (client→server) and writes to s2c (server→client).
        var readCh  = new SpscSharedMemory(name + "_c2s_data", create: true);
        var writeCh = new SpscSharedMemory(name + "_s2c_data", create: true);

        Console.Error.WriteLine("ready");
        Console.Error.Flush();

        return new SpscDuplexPipe(writeCh, readCh);
    }

    /// <summary>
    /// Client side: waits for the server ready signal then opens both ring buffers.
    /// Returns an <see cref="IDuplexPipe"/> that is also <see cref="IDisposable"/>;
    /// cast to <see cref="IDisposable"/> when tearing down.
    /// </summary>
    public static async Task<IDuplexPipe> ConnectClientDuplexPipeAsync(
        string name, System.Diagnostics.Process serverProcess, CancellationToken ct = default)
    {
        await serverProcess.StandardError.ReadLineAsync(ct);

        // Client writes to c2s and reads from s2c.
        var writeCh = new SpscSharedMemory(name + "_c2s_data", create: false);
        var readCh  = new SpscSharedMemory(name + "_s2c_data", create: false);

        return new SpscDuplexPipe(writeCh, readCh);
    }

    // ── Mux transport: SpscDuplexPipe wrapped as Stream for MultiplexingStream ──
    //
    // PipeExtensions.AsStream(IDuplexPipe) is a thin wrapper that reads/writes
    // through the pipe's PipeReader / PipeWriter without adding a Task.Run layer,
    // so the ring-buffer spin-wait latency is preserved.  MultiplexingStream is
    // then layered on top to enable Stream/PipeReader RPC parameters.

    /// <summary>
    /// Server side: creates the ring buffers as a <see cref="SpscSharedMemoryStream"/> and
    /// signals readiness.  This stream is suitable for wrapping with MultiplexingStream.
    /// </summary>
    public static Stream CreateServerMuxStream(string name)
    {
        // Server reads from c2s and writes to s2c.
        var readCh  = new SpscSharedMemory(name + "_c2s_data", create: true);
        var writeCh = new SpscSharedMemory(name + "_s2c_data", create: true);

        Console.Error.WriteLine("ready");
        Console.Error.Flush();

        return new SpscSharedMemoryStream(writeCh, readCh);
    }

    /// <summary>
    /// Client side: waits for the server ready signal then opens both ring buffers as a Stream.
    /// </summary>
    public static async Task<Stream> ConnectClientMuxStreamAsync(
        string name, System.Diagnostics.Process serverProcess, CancellationToken ct = default)
    {
        await serverProcess.StandardError.ReadLineAsync(ct);

        var writeCh = new SpscSharedMemory(name + "_c2s_data", create: false);
        var readCh  = new SpscSharedMemory(name + "_s2c_data", create: false);

        return new SpscSharedMemoryStream(writeCh, readCh);
    }
}
