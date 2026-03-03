using System.IO.Pipes;

namespace StreamJsonRpcBenchmark.Transport;

public static class NamedPipeTransport
{
    /// <summary>Called in the server process. Creates the server-side pipe and signals readiness,
    /// then blocks until the client connects.</summary>
    public static async Task<Stream> ConnectServerAsync(string name, CancellationToken ct = default)
    {
        var server = new NamedPipeServerStream(
            name, PipeDirection.InOut, maxNumberOfServerInstances: 1,
            PipeTransmissionMode.Byte, PipeOptions.Asynchronous);

        // Signal ready to parent process before blocking on connection.
        Console.Error.WriteLine("ready");
        await Console.Error.FlushAsync();

        await server.WaitForConnectionAsync(ct);
        return server;
    }

    /// <summary>Called in the client process. Waits for server ready signal, then connects.</summary>
    public static async Task<Stream> ConnectClientAsync(
        string name, System.Diagnostics.Process serverProcess, CancellationToken ct = default)
    {
        // Wait for server to signal it is listening.
        await serverProcess.StandardError.ReadLineAsync(ct);

        var client = new NamedPipeClientStream(".", name, PipeDirection.InOut, PipeOptions.Asynchronous);
        await client.ConnectAsync(5_000, ct);
        return client;
    }
}
