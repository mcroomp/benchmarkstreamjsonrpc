using System.Buffers;
using System.Runtime.InteropServices;
using SharedMemory;

namespace StreamJsonRpcBenchmark.Transport;

/// <summary>
/// Wraps a <see cref="CircularBuffer"/> (one directional – either read or write) as a
/// <see cref="Stream"/>. Framing: each node in the circular buffer carries a 4-byte
/// little-endian length prefix followed by up to (NodeBufferSize-4) bytes of payload.
/// This lets the writer send variable-length chunks smaller than one node, and lets the
/// reader stitch or split across calls transparently.
/// </summary>
internal sealed class CircularBufferStream : Stream
{
    private const int HeaderBytes = 4;

    private readonly CircularBuffer _buffer;
    private readonly bool _canRead;
    private readonly int _maxDataPerNode;

    // Backlog: leftover bytes from a node that the last Read() call couldn't consume.
    private byte[]? _backlog;
    private int _backlogOffset;
    private int _backlogCount;

    public CircularBufferStream(CircularBuffer buffer, bool isReader)
    {
        _buffer = buffer;
        _canRead = isReader;
        _maxDataPerNode = buffer.NodeBufferSize - HeaderBytes;
    }

    public override bool CanRead => _canRead;
    public override bool CanWrite => !_canRead;
    public override bool CanSeek => false;
    public override long Length => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    // ── Write ────────────────────────────────────────────────────────────────

    public override void Write(byte[] buffer, int offset, int count)
    {
        if (!CanWrite) throw new NotSupportedException();
        int remaining = count;
        while (remaining > 0)
        {
            int chunk = Math.Min(remaining, _maxDataPerNode);
            // Build a node-sized payload: [4-byte length][data]
            var node = ArrayPool<byte>.Shared.Rent(HeaderBytes + chunk);
            try
            {
                BitConverter.TryWriteBytes(node.AsSpan(0, HeaderBytes), chunk);
                buffer.AsSpan(offset, chunk).CopyTo(node.AsSpan(HeaderBytes));
                _buffer.Write(node, 0, Timeout.Infinite);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(node);
            }
            offset += chunk;
            remaining -= chunk;
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
        Task.Run(() => Write(buffer, offset, count), ct);

    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default)
    {
        // Avoid a copy when the underlying memory is array-backed.
        if (MemoryMarshal.TryGetArray(buffer, out ArraySegment<byte> seg))
            return new ValueTask(Task.Run(() => Write(seg.Array!, seg.Offset, seg.Count), ct));

        var copy = buffer.ToArray();
        return new ValueTask(Task.Run(() => Write(copy, 0, copy.Length), ct));
    }

    // ── Read ─────────────────────────────────────────────────────────────────

    public override int Read(byte[] buffer, int offset, int count)
    {
        if (!CanRead) throw new NotSupportedException();

        // Drain backlog from the previous node read first.
        if (_backlogCount > 0)
        {
            int take = Math.Min(count, _backlogCount);
            Array.Copy(_backlog!, _backlogOffset, buffer, offset, take);
            _backlogOffset += take;
            _backlogCount -= take;
            return take;
        }

        // Pull the next node. We rent a buffer at least as large as a full node.
        int nodeCapacity = _buffer.NodeBufferSize;
        var node = ArrayPool<byte>.Shared.Rent(nodeCapacity);
        try
        {
            int nodeLen = _buffer.Read(node, 0, Timeout.Infinite);
            if (nodeLen < HeaderBytes) return 0; // should not happen

            int dataLen = BitConverter.ToInt32(node, 0);
            if (dataLen <= 0) return 0;

            int take = Math.Min(count, dataLen);
            Array.Copy(node, HeaderBytes, buffer, offset, take);

            if (dataLen > take)
            {
                // Keep the rest in the backlog.
                var bl = new byte[dataLen - take];
                Array.Copy(node, HeaderBytes + take, bl, 0, bl.Length);
                _backlog = bl;
                _backlogOffset = 0;
                _backlogCount = bl.Length;
            }

            return take;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(node);
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
        Task.Run(() => Read(buffer, offset, count), ct);

    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
    {
        if (MemoryMarshal.TryGetArray((ReadOnlyMemory<byte>)buffer, out ArraySegment<byte> seg))
            return new ValueTask<int>(Task.Run(() => Read(seg.Array!, seg.Offset, seg.Count), ct));

        return new ValueTask<int>(Task.Run(() =>
        {
            var tmp = ArrayPool<byte>.Shared.Rent(buffer.Length);
            try
            {
                int read = Read(tmp, 0, buffer.Length);
                tmp.AsMemory(0, read).CopyTo(buffer);
                return read;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(tmp);
            }
        }, ct));
    }

    public override void Flush() { /* no-op */ }
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing) _buffer.Dispose();
        base.Dispose(disposing);
    }
}
