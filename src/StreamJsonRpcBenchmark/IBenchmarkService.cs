using System.IO.Pipelines;
using PolyType;
using StreamJsonRpc;

namespace StreamJsonRpcBenchmark;

[JsonRpcContract]
[GenerateShape(IncludeMethods = MethodShapeFlags.PublicInstance)]
public partial interface IBenchmarkService
{
    Task PingAsync(CancellationToken ct = default);

    Task<SampleResponse> EchoAsync(SampleRequest request, CancellationToken ct = default);

    Task<SampleResponse> EchoWithStreamAsync(SampleRequest request, Stream data, CancellationToken ct = default);

    Task<SampleResponse> EchoWithPipeAsync(SampleRequest request, PipeReader data, CancellationToken ct = default);

    /// <summary>
    /// Server writes <paramref name="dataLength"/> bytes back to the client over a
    /// pre-negotiated MultiplexingStream channel ("seeded-data"), bypassing the
    /// per-call sub-channel creation that StreamJsonRpc uses for Stream/PipeReader params.
    /// </summary>
    Task<SampleResponse> EchoWithSeededChannelAsync(SampleRequest request, int dataLength, CancellationToken ct = default);
}
