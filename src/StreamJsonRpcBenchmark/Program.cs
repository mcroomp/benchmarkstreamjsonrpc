using BenchmarkDotNet.Running;
using StreamJsonRpcBenchmark;
using StreamJsonRpcBenchmark.Transport;

// Server mode: spawned by the benchmark client.
// Usage: <exe> server <NamedPipe|SharedMemory> <connection-name>
if (args.Length == 3 && args[0].Equals("server", StringComparison.OrdinalIgnoreCase))
{
    var transport = Enum.Parse<TransportKind>(args[1], ignoreCase: true);
    await ServerMode.RunAsync(transport, args[2]);
    return;
}

// Benchmark mode: run with BenchmarkDotNet.
// Pass --filter *Basic* or --filter *Stream* to run a subset.
// Run without args for the interactive benchmark switcher.
BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
