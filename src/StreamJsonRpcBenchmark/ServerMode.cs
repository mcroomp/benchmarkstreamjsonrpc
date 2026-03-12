using Nerdbank.Streams;
using StreamJsonRpc;
using StreamJsonRpcBenchmark.Transport;

namespace StreamJsonRpcBenchmark;

public static class ServerMode
{
    /// <summary>
    /// Entry point when the process is spawned as the RPC server child.
    /// Usage: server &lt;namedpipe|sharedmemory|sharedmemorydirect&gt; &lt;connection-name&gt;
    /// </summary>
    public static async Task RunAsync(TransportKind transport, string name)
    {
        Console.SetIn(TextReader.Null);
        Console.SetOut(TextWriter.Null);

        if (transport == TransportKind.SharedMemoryDirect)
        {
            // Direct IDuplexPipe path — no MultiplexingStream.
            using var pipe = (IDisposable)SharedMemoryTransport.CreateServerDuplexPipe(name);
            var duplexPipe = (System.IO.Pipelines.IDuplexPipe)pipe;

            var formatter = new MessagePackFormatter();
            var handler   = new LengthHeaderMessageHandler(duplexPipe, formatter);
            var rpc       = new JsonRpc(handler);
            rpc.AddLocalRpcTarget(new BenchmarkServiceImpl());
            rpc.StartListening();
            await rpc.Completion;
            return;
        }

        // ── Stream-based transports ────────────────────────────────────────────
        Stream transportStream = transport switch
        {
            TransportKind.NamedPipe       => await NamedPipeTransport.ConnectServerAsync(name),
            TransportKind.SharedMemory    => SharedMemoryTransport.CreateServerStream(name),
            TransportKind.SharedMemoryMux => SharedMemoryTransport.CreateServerMuxStream(name),
            _                             => throw new ArgumentOutOfRangeException(nameof(transport))
        };

        await using var mxStream = await MultiplexingStream.CreateAsync(
            transportStream,
            new MultiplexingStream.Options { ProtocolMajorVersion = 3 });

        var channel       = await mxStream.AcceptChannelAsync("rpc");
        var seededChannel = await mxStream.AcceptChannelAsync("seeded-data");

        var mxFormatter = new MessagePackFormatter();
        mxFormatter.MultiplexingStream = mxStream;

        var mxHandler = new LengthHeaderMessageHandler(channel, mxFormatter);
        var mxRpc     = new JsonRpc(mxHandler);
        mxRpc.AddLocalRpcTarget(new BenchmarkServiceImpl(seededChannel));
        mxRpc.StartListening();
        await mxRpc.Completion;
    }
}
