using BenchmarkDotNet.Attributes;
using StreamJsonRpcBenchmark.Transport;

namespace StreamJsonRpcBenchmark.Benchmarks;

/// <summary>
/// Benchmarks latency of Ping (no payload) and Echo (MessagePack struct round-trip),
/// across both transport types.
/// The RPC connection is established once in GlobalSetup and stays warm for all iterations.
/// </summary>
[MemoryDiagnoser]
[WarmupCount(5)]
[MinIterationCount(20), MaxIterationCount(100)]
public class BasicBenchmarks : BenchmarkBase
{
    [Params(TransportKind.NamedPipe, TransportKind.SharedMemory, TransportKind.SharedMemoryDirect, TransportKind.SharedMemoryMux)]
    public override TransportKind Transport { get; set; }

    private static readonly SampleRequest _request = new()
    {
        Id = 42,
        Value = 1234,
        Label = "hello-world",
    };

    [GlobalSetup]
    public Task Setup() => SetupAsync();

    [GlobalCleanup]
    public Task Cleanup() => CleanupAsync();

    [Benchmark(Description = "Ping")]
    public Task Ping() => Proxy.PingAsync();

    [Benchmark(Description = "Echo (struct)")]
    public Task<SampleResponse> Echo() => Proxy.EchoAsync(_request);
}
