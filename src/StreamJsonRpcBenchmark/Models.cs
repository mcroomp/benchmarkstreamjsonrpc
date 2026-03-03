using MessagePack;

namespace StreamJsonRpcBenchmark;

[MessagePackObject]
public class SampleRequest
{
    [Key(0)] public int Id { get; set; }
    [Key(1)] public int Value { get; set; }
    [Key(2)] public string Label { get; set; } = string.Empty;
}

[MessagePackObject]
public class SampleResponse
{
    [Key(0)] public int Id { get; set; }
    [Key(1)] public long BytesReceived { get; set; }
    [Key(2)] public string Status { get; set; } = string.Empty;
}
