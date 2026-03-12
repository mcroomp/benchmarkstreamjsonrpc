using System.Diagnostics;
using System.IO.Pipelines;
using BenchmarkDotNet.Attributes;
using Nerdbank.Streams;
using StreamJsonRpc;
using StreamJsonRpcBenchmark.Transport;

namespace StreamJsonRpcBenchmark.Benchmarks;

/// <summary>
/// Shared setup/teardown logic: spawns a child server process over the chosen transport,
/// establishes the RPC stack, and exposes a typed proxy.
///
/// SharedMemory / NamedPipe / SharedMemoryMux:
///   Transport Stream → MultiplexingStream → Channel (IDuplexPipe)
///   → LengthHeaderMessageHandler → JsonRpc
///
/// SharedMemoryDirect:
///   SpscDuplexPipe (IDuplexPipe) → LengthHeaderMessageHandler → JsonRpc
///   (MultiplexingStream bypassed; Stream/PipeReader RPC args not supported.)
/// </summary>
public abstract class BenchmarkBase
{
    private Process?               _serverProcess;
    private MultiplexingStream?    _mxStream;
    private IDuplexPipe?           _directPipe;
    private JsonRpc?               _rpc;

    protected IBenchmarkService Proxy { get; private set; } = null!;

    /// <summary>
    /// Pre-negotiated MultiplexingStream channel for the seeded-channel benchmark.
    /// Null for SharedMemoryDirect (MultiplexingStream is not used).
    /// </summary>
    protected MultiplexingStream.Channel? SeededChannel { get; private set; }

    public abstract TransportKind Transport { get; set; }

    protected async Task SetupAsync()
    {
        var connectionName = $"sjrpc-{Guid.NewGuid():N}";

        var assemblyPath = typeof(BenchmarkBase).Assembly.Location;
        _serverProcess = new Process
        {
            StartInfo = new ProcessStartInfo
            {
                FileName             = "dotnet",
                Arguments            = $"\"{assemblyPath}\" server {Transport} {connectionName}",
                RedirectStandardError = true,
                UseShellExecute      = false,
                CreateNoWindow       = true,
            }
        };
        _serverProcess.Start();

        if (Transport == TransportKind.SharedMemoryDirect)
        {
            // Direct IDuplexPipe path — no MultiplexingStream, no seeded channel.
            _directPipe = await SharedMemoryTransport.ConnectClientDuplexPipeAsync(
                connectionName, _serverProcess);

            var formatter = new MessagePackFormatter();
            // MultiplexingStream is not available; pipe-transfer RPC args are unsupported
            // on this transport (fine for BasicBenchmarks which only use plain structs).

            _rpc = new JsonRpc(new LengthHeaderMessageHandler(_directPipe, formatter));
            _rpc.StartListening();
            Proxy = _rpc.Attach<IBenchmarkService>();
            return;
        }

        // ── Stream-based transports (NamedPipe, SharedMemory, SharedMemoryMux) ─
        Stream transportStream = Transport switch
        {
            TransportKind.NamedPipe       => await NamedPipeTransport.ConnectClientAsync(connectionName, _serverProcess),
            TransportKind.SharedMemory    => await SharedMemoryTransport.ConnectClientAsync(connectionName, _serverProcess),
            TransportKind.SharedMemoryMux => await SharedMemoryTransport.ConnectClientMuxStreamAsync(connectionName, _serverProcess),
            _                             => throw new ArgumentOutOfRangeException()
        };

        _mxStream = await MultiplexingStream.CreateAsync(
            transportStream,
            new MultiplexingStream.Options { ProtocolMajorVersion = 3 });

        var channel = await _mxStream.OfferChannelAsync("rpc");
        SeededChannel = await _mxStream.OfferChannelAsync("seeded-data");

        var mxFormatter = new MessagePackFormatter();
        mxFormatter.MultiplexingStream = _mxStream;

        _rpc = new JsonRpc(new LengthHeaderMessageHandler(channel, mxFormatter));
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

        if (_directPipe is IDisposable disposablePipe)
        {
            disposablePipe.Dispose();
            _directPipe = null;
        }

        if (_mxStream is not null)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            try { await _mxStream.DisposeAsync().AsTask().WaitAsync(cts.Token); }
            catch { /* timeout or transport error during shutdown */ }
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
