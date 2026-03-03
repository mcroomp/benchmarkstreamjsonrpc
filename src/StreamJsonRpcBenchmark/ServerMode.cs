using Nerdbank.Streams;
using StreamJsonRpc;
using StreamJsonRpcBenchmark.Transport;

namespace StreamJsonRpcBenchmark;

public static class ServerMode
{
    /// <summary>
    /// Entry point when the process is spawned as the RPC server child.
    /// Usage: server &lt;namedpipe|sharedmemory&gt; &lt;connection-name&gt;
    /// </summary>
    public static async Task RunAsync(TransportKind transport, string name)
    {
        // Redirect Console.In/Out so accidental writes don't corrupt any binary protocol
        // that runs over stdout (named pipe uses its own handle, but be defensive).
        Console.SetIn(TextReader.Null);
        Console.SetOut(TextWriter.Null);

        Stream transportStream = transport switch
        {
            TransportKind.NamedPipe => await NamedPipeTransport.ConnectServerAsync(name),
            TransportKind.SharedMemory => SharedMemoryTransport.CreateServerStream(name),
            _ => throw new ArgumentOutOfRangeException(nameof(transport))
        };

        await using var mxStream = await MultiplexingStream.CreateAsync(
            transportStream,
            new MultiplexingStream.Options { ProtocolMajorVersion = 3 });

        var channel = await mxStream.AcceptChannelAsync("rpc");

        // Accept the pre-negotiated data channel used by EchoWithSeededChannelAsync.
        var seededChannel = await mxStream.AcceptChannelAsync("seeded-data");

        var formatter = new MessagePackFormatter();
        formatter.MultiplexingStream = mxStream;

        var handler = new LengthHeaderMessageHandler(channel, formatter);
        var rpc = new JsonRpc(handler);
        rpc.AddLocalRpcTarget(new BenchmarkServiceImpl(seededChannel));
        rpc.StartListening();

        // Run until the client disconnects.
        await rpc.Completion;
    }
}
