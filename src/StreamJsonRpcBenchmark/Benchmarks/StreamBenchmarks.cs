using System.IO.Pipelines;
using BenchmarkDotNet.Attributes;
using StreamJsonRpcBenchmark.Transport;

namespace StreamJsonRpcBenchmark.Benchmarks;

/// <summary>
/// Benchmarks latency of sending a stream (Stream and PipeReader) as an RPC parameter,
/// parameterized by transport type and payload size (64 KB and 1 MB).
///
/// The RPC connection is established once in GlobalSetup and stays warm for all iterations.
/// Stream/pipe objects are prepared in IterationSetup (untimed) so the benchmark body
/// measures only the RPC round-trip itself.
/// </summary>
[MemoryDiagnoser]
[WarmupCount(3)]
[MinIterationCount(10), MaxIterationCount(50)]
public class StreamBenchmarks : BenchmarkBase
{
    [Params(TransportKind.NamedPipe, TransportKind.SharedMemory, TransportKind.SharedMemoryMux)]
    public override TransportKind Transport { get; set; }

    /// <summary>Payload size in bytes.</summary>
    [Params(64 * 1024, 1 * 1024 * 1024)]
    public int StreamSize { get; set; }

    private static readonly SampleRequest _request = new()
    {
        Id = 7,
        Value = 99,
        Label = "stream-test",
    };

    private byte[] _data = [];

    // Pre-allocated read buffer and stream for EchoWithSeededChannel (reused across iterations).
    private byte[] _seededReadBuffer = [];
    private Stream? _seededInputStream;

    // Pre-allocated per-iteration state — created in IterationSetup (untimed).
    private MemoryStream? _streamArg;
    private MemoryStream? _pipeUnderlyingStream;
    private PipeReader? _pipeArg;

    [GlobalSetup]
    public async Task Setup()
    {
        await SetupAsync();
        _data = new byte[StreamSize];
        // Deterministic pattern so the JIT can't optimise the copy away.
        for (int i = 0; i < _data.Length; i++)
            _data[i] = (byte)(i & 0xFF);
        _seededReadBuffer = new byte[StreamSize];
        // Wrap the channel's PipeReader as a Stream once; reuse the wrapper every iteration.
        _seededInputStream = SeededChannel!.Input.AsStream(leaveOpen: true);
    }

    [GlobalCleanup]
    public Task Cleanup() => CleanupAsync();

    // ── per-iteration stream preparation (untimed) ──────────────────────────

    [IterationSetup(Targets = [nameof(EchoWithStream)])]
    public void PrepareStream()
    {
        // Wrap the existing byte array — zero extra allocation for the payload bytes.
        _streamArg = new MemoryStream(_data, writable: false);
    }

    [IterationSetup(Targets = [nameof(EchoWithPipe)])]
    public void PreparePipe()
    {
        _pipeUnderlyingStream = new MemoryStream(_data, writable: false);
        _pipeArg = PipeReader.Create(_pipeUnderlyingStream);
    }

    [IterationCleanup(Targets = [nameof(EchoWithPipe)])]
    public void CleanupPipe()
    {
        // Complete synchronously — the pipe was fully consumed by the RPC call.
        _pipeArg?.Complete();
        _pipeArg = null;
        _pipeUnderlyingStream = null;
    }

    // ── benchmarks (timed) ───────────────────────────────────────────────────

    [Benchmark(Description = "EchoWithStream")]
    public Task<SampleResponse> EchoWithStream() =>
        Proxy.EchoWithStreamAsync(_request, _streamArg!);

    [Benchmark(Description = "EchoWithPipe")]
    public Task<SampleResponse> EchoWithPipe() =>
        Proxy.EchoWithPipeAsync(_request, _pipeArg!);

    /// <summary>
    /// Server pushes <see cref="StreamSize"/> bytes back to the client over a single
    /// long-lived MultiplexingStream channel ("seeded-data") that was negotiated once
    /// during GlobalSetup.  No per-call sub-channel is created or torn down.
    /// </summary>
    [Benchmark(Description = "EchoWithSeededChannel")]
    public async Task<SampleResponse> EchoWithSeededChannel()
    {
        // Start the RPC call — server will write StreamSize bytes to the seeded channel.
        var rpcTask = Proxy.EchoWithSeededChannelAsync(_request, _data.Length);

        // Drain the seeded channel while the RPC call is in flight.
        var bytesRead = 0;
        while (bytesRead < _data.Length)
            bytesRead += await _seededInputStream!.ReadAsync(
                _seededReadBuffer.AsMemory(bytesRead));

        return await rpcTask;
    }
}
