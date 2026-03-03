using System.Buffers;
using System.IO.Pipelines;
using Nerdbank.Streams;

namespace StreamJsonRpcBenchmark;

public class BenchmarkServiceImpl : IBenchmarkService
{
    // Pre-allocated response data for the seeded-channel benchmark.
    // 1 MB is the largest payload tested; smaller requests slice into it.
    private static readonly byte[] _seededResponseData;

    static BenchmarkServiceImpl()
    {
        _seededResponseData = new byte[1 * 1024 * 1024];
        for (int i = 0; i < _seededResponseData.Length; i++)
            _seededResponseData[i] = (byte)(i & 0xFF);
    }

    private readonly MultiplexingStream.Channel? _seededChannel;

    public BenchmarkServiceImpl() { }

    public BenchmarkServiceImpl(MultiplexingStream.Channel seededChannel)
    {
        _seededChannel = seededChannel;
    }

    public Task PingAsync(CancellationToken ct = default) => Task.CompletedTask;

    public Task<SampleResponse> EchoAsync(SampleRequest request, CancellationToken ct = default) =>
        Task.FromResult(new SampleResponse { Id = request.Id, BytesReceived = 0, Status = "ok" });

    public async Task<SampleResponse> EchoWithStreamAsync(SampleRequest request, Stream data, CancellationToken ct = default)
    {
        long total = 0;
        var buf = ArrayPool<byte>.Shared.Rent(65536);
        try
        {
            int read;
            while ((read = await data.ReadAsync(buf, 0, buf.Length, ct)) > 0)
                total += read;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }
        return new SampleResponse { Id = request.Id, BytesReceived = total, Status = "ok" };
    }

    public async Task<SampleResponse> EchoWithPipeAsync(SampleRequest request, PipeReader data, CancellationToken ct = default)
    {
        long total = 0;
        while (true)
        {
            var result = await data.ReadAsync(ct);
            total += result.Buffer.Length;
            data.AdvanceTo(result.Buffer.End);
            if (result.IsCompleted) break;
        }
        return new SampleResponse { Id = request.Id, BytesReceived = total, Status = "ok" };
    }

    public async Task<SampleResponse> EchoWithSeededChannelAsync(SampleRequest request, int dataLength, CancellationToken ct = default)
    {
        // Write the requested slice of pre-allocated data directly onto the seeded channel.
        // The client reads from the same channel concurrently, so no deadlock is possible.
        await _seededChannel!.Output.WriteAsync(_seededResponseData.AsMemory(0, dataLength), ct);
        return new SampleResponse { Id = request.Id, BytesReceived = dataLength, Status = "ok" };
    }
}
