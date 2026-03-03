using System.Diagnostics;
using BenchmarkDotNet.Attributes;
using Nerdbank.Streams;
using StreamJsonRpc;
using StreamJsonRpcBenchmark.Transport;

namespace StreamJsonRpcBenchmark.Benchmarks;

/// <summary>
/// Shared setup/teardown logic: spawns a child server process over the chosen transport,
/// establishes MultiplexingStream + JsonRpc with MessagePack, and exposes a typed proxy.
/// </summary>
public abstract class BenchmarkBase
{
    private Process? _serverProcess;
    private MultiplexingStream? _mxStream;
    private JsonRpc? _rpc;

    protected IBenchmarkService Proxy { get; private set; } = null!;

    /// <summary>
    /// Pre-negotiated MultiplexingStream channel for the seeded-channel benchmark.
    /// Offered by the client in SetupAsync; accepted by the server in ServerMode.
    /// </summary>
    protected MultiplexingStream.Channel? SeededChannel { get; private set; }

    // Subclasses declare [Params] for Transport.
    public abstract TransportKind Transport { get; set; }

    protected async Task SetupAsync()
    {
        var connectionName = $"sjrpc-{Guid.NewGuid():N}";

        // BenchmarkDotNet runs benchmarks inside a child process launched as:
        //   dotnet <rebuilt-assembly.dll> --anonymousPipes ...
        // So Environment.ProcessPath is dotnet.exe, not our exe. Spawning with that
        // filename causes .NET to look for a CLI tool named "server", which fails.
        // Always use  dotnet <assembly.dll>  so it works from both dotnet-run and
        // self-contained invocations.
        var assemblyPath = typeof(BenchmarkBase).Assembly.Location;

        _serverProcess = new Process
        {
            StartInfo = new ProcessStartInfo
            {
                FileName = "dotnet",
                Arguments = $"\"{assemblyPath}\" server {Transport} {connectionName}",
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            }
        };
        _serverProcess.Start();

        Stream transportStream = Transport switch
        {
            TransportKind.NamedPipe => await NamedPipeTransport.ConnectClientAsync(connectionName, _serverProcess),
            TransportKind.SharedMemory => await SharedMemoryTransport.ConnectClientAsync(connectionName, _serverProcess),
            _ => throw new ArgumentOutOfRangeException()
        };

        _mxStream = await MultiplexingStream.CreateAsync(
            transportStream,
            new MultiplexingStream.Options { ProtocolMajorVersion = 3 });

        var channel = await _mxStream.OfferChannelAsync("rpc");

        // Offer the seeded-data channel that the server's BenchmarkServiceImpl will accept.
        SeededChannel = await _mxStream.OfferChannelAsync("seeded-data");

        var formatter = new MessagePackFormatter();
        formatter.MultiplexingStream = _mxStream;

        _rpc = new JsonRpc(new LengthHeaderMessageHandler(channel, formatter));
        _rpc.StartListening();

        Proxy = _rpc.Attach<IBenchmarkService>();
    }

    protected async Task CleanupAsync()
    {
        if (_rpc is not null)
        {
            _rpc.Dispose();
            _rpc = null;
        }
        if (_mxStream is not null)
        {
            // The MuxStream close handshake goes over the transport. If the server has
            // already torn down its side (shared-memory transport), the underlying
            // CircularBufferStream read will never get a close frame. Cap the wait so
            // cleanup never hangs indefinitely.
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            try { await _mxStream.DisposeAsync().AsTask().WaitAsync(cts.Token); }
            catch { /* timeout or transport error during shutdown – proceed to kill */ }
            _mxStream = null;
        }
        if (_serverProcess is not null && !_serverProcess.HasExited)
        {
            _serverProcess.Kill();
            await _serverProcess.WaitForExitAsync();
        }
        _serverProcess?.Dispose();
        _serverProcess = null;
    }
}
