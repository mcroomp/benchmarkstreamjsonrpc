using System.Buffers;
using System.IO.MemoryMappedFiles;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace StreamJsonRpcBenchmark.Transport;

// ─────────────────────────────────────────────────────────────────────────────
//  1. SpscSharedMemory  –  raw lock-free ring buffer in Windows shared memory
// ─────────────────────────────────────────────────────────────────────────────
//
//  Memory layout (total = HeaderSize + BufferSize bytes):
//
//    Offset   Size  Field
//    0        4     WriteIdx   – writer-owned; physical slot = WriteIdx & Mask
//    4        4     ReadIdx    – reader-owned; same modulo convention
//    8        4     WriterClosed – set to 1 once the writer is done
//    12       4     ReaderWaiting – set to 1 by the reader before it blocks
//    16       48    padding (complete cache line)
//    64       N     Ring data  (N = BufferSize, must be a power of two)
//
//  Synchronisation: single-producer / single-consumer, no locks.
//
//  Latency strategy ("futex-lite"):
//    1. Spin briefly in user space (avoids every kernel crossing on the hot path).
//    2. Set ReaderWaiting = 1, re-check after a memory barrier, then block on a
//       named auto-reset EventWaitHandle with a short timeout.
//    3. The writer only calls DataEvent.Set() when it sees ReaderWaiting == 1,
//       so extra syscalls on the fast path are zero.
[System.Runtime.Versioning.SupportedOSPlatform("windows")]
internal sealed unsafe class SpscSharedMemory : IDisposable
{
    private const int OffWriteIdx      = 0;
    private const int OffReadIdx       = 4;
    private const int OffWriterClosed  = 8;
    private const int OffReaderWaiting = 12;
    internal const int HeaderSize      = 64;  // one x86 cache line

    public const int DefaultBufferSize = 4 * 1024 * 1024;  // 4 MiB

    // Spin budget before falling back to the kernel event.
    // Thread.SpinWait(30) ≈ 0.3–0.6 µs on modern hardware;
    // 200 iterations ≈ 60–120 µs total — enough to catch sub-ms RPC replies
    // without burning a whole core.
    private const int SpinIter    = 200;
    private const int SpinWaitPer = 30;

    private readonly MemoryMappedFile         _mmf;
    private readonly MemoryMappedViewAccessor _view;
    private byte*                             _base;
    internal readonly int                     BufferSize;
    internal readonly uint                    Mask;
    internal readonly EventWaitHandle         DataEvent;
    private bool                              _disposed;

    // ── Header field refs (always via Volatile.Read / Volatile.Write) ─────────

    internal ref uint WriteIdx      => ref *(uint*)(_base + OffWriteIdx);
    internal ref uint ReadIdx       => ref *(uint*)(_base + OffReadIdx);
    internal ref uint WriterClosed  => ref *(uint*)(_base + OffWriterClosed);
    internal ref uint ReaderWaiting => ref *(uint*)(_base + OffReaderWaiting);
    internal byte*    Data          => _base + HeaderSize;

    // ─────────────────────────────────────────────────────────────────────────

    /// <param name="name">Unique name for the shared region and its associated event.</param>
    /// <param name="create">
    ///   <see langword="true"/> to create (server side);
    ///   <see langword="false"/> to open an existing region (client side).
    /// </param>
    public SpscSharedMemory(string name, bool create, int bufferSize = DefaultBufferSize)
    {
        if ((bufferSize & (bufferSize - 1)) != 0)
            throw new ArgumentException("bufferSize must be a power of two.", nameof(bufferSize));

        BufferSize = bufferSize;
        Mask       = (uint)(bufferSize - 1);

        long total = HeaderSize + bufferSize;
        _mmf = create
            ? MemoryMappedFile.CreateNew(name, total)
            : OpenExisting(name);

        _view = _mmf.CreateViewAccessor(0, total);
        _view.SafeMemoryMappedViewHandle.AcquirePointer(ref _base);

        // Both processes open the same named auto-reset event; the first caller
        // creates it and the other opens the existing one.
        DataEvent = new EventWaitHandle(false, EventResetMode.AutoReset, name + "_evt");
    }

    private static MemoryMappedFile OpenExisting(string name)
        => MemoryMappedFile.OpenExisting(name, MemoryMappedFileRights.ReadWrite);

    // ── Writer-side ───────────────────────────────────────────────────────────

    /// <summary>
    /// Returns a contiguous span of available write space starting at the current
    /// <see cref="WriteIdx"/>. Spins until at least one byte of space is free.
    /// </summary>
    public Span<byte> GetWriteSpan(CancellationToken ct)
    {
        while (true)
        {
            uint wp    = Volatile.Read(ref WriteIdx);
            uint rp    = Volatile.Read(ref ReadIdx);
            int  space = BufferSize - 1 - (int)((wp - rp) & Mask);
            if (space > 0)
            {
                int phys = (int)(wp & Mask);
                return new Span<byte>(Data + phys, Math.Min(space, BufferSize - phys));
            }
            ct.ThrowIfCancellationRequested();
            Thread.SpinWait(50);
        }
    }

    /// <summary>
    /// Publish <paramref name="bytes"/> written bytes and signal the reader
    /// if it is sleeping.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void CommitWrite(int bytes)
    {
        Volatile.Write(ref WriteIdx, Volatile.Read(ref WriteIdx) + (uint)bytes);
        if (Volatile.Read(ref ReaderWaiting) != 0)
            DataEvent.Set();
    }

    /// <summary>Signal EOF; wakes any sleeping reader.</summary>
    public void MarkWriterClosed()
    {
        Volatile.Write(ref WriterClosed, 1);
        DataEvent.Set();
    }

    // ── Reader-side ───────────────────────────────────────────────────────────

    /// <summary>
    /// Copy up to <paramref name="dst"/>.Length bytes from the ring buffer.
    /// Blocks (spin → kernel event) until at least one byte is available or EOF.
    /// Returns 0 on EOF.
    /// </summary>
    public int Read(Span<byte> dst, CancellationToken ct)
    {
        while (true)
        {
            uint wp    = Volatile.Read(ref WriteIdx);
            uint rp    = Volatile.Read(ref ReadIdx);
            int  avail = (int)((wp - rp) & Mask);

            if (avail > 0)
            {
                int count = Math.Min(dst.Length, avail);
                int phys  = (int)(rp & Mask);
                int toEnd = BufferSize - phys;

                if (count <= toEnd)
                    new Span<byte>(Data + phys, count).CopyTo(dst[..count]);
                else
                {
                    new Span<byte>(Data + phys, toEnd).CopyTo(dst[..toEnd]);
                    new Span<byte>(Data, count - toEnd).CopyTo(dst[toEnd..]);
                }

                Volatile.Write(ref ReadIdx, rp + (uint)count);
                return count;
            }

            if (Volatile.Read(ref WriterClosed) != 0) return 0;
            ct.ThrowIfCancellationRequested();
            BlockUntilData(ct);
        }
    }

    internal void BlockUntilData(CancellationToken ct)
    {
        // Phase 1: pure spin (no OS calls).
        for (int i = 0; i < SpinIter; i++)
        {
            Thread.SpinWait(SpinWaitPer);
            if (HasDataOrEof()) return;
        }

        // Phase 2: advertise "I'm about to sleep", do a final check after the
        // memory barrier (volatile write), then block.  The writer signals DataEvent
        // only when ReaderWaiting == 1, so no wakeups are missed and no unnecessary
        // syscalls occur on the fast path.
        Volatile.Write(ref ReaderWaiting, 1);
        try
        {
            if (HasDataOrEof()) return;
            while (!DataEvent.WaitOne(5))  // short timeout enables ct polling
            {
                ct.ThrowIfCancellationRequested();
                if (HasDataOrEof()) return;
            }
        }
        finally { Volatile.Write(ref ReaderWaiting, 0); }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool HasDataOrEof()
    {
        uint wp = Volatile.Read(ref WriteIdx);
        uint rp = Volatile.Read(ref ReadIdx);
        return ((wp - rp) & Mask) > 0 || Volatile.Read(ref WriterClosed) != 0;
    }

    // ── IDisposable ───────────────────────────────────────────────────────────

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _view.SafeMemoryMappedViewHandle.ReleasePointer();
        _view.Dispose();
        _mmf.Dispose();
        DataEvent.Dispose();
    }
}

// ─────────────────────────────────────────────────────────────────────────────
//  2. SpscRingPipeWriter  –  PipeWriter whose buffer IS the ring buffer
// ─────────────────────────────────────────────────────────────────────────────
//
//  GetSpan / GetMemory return a span / Memory<byte> that points directly into
//  the shared memory region, so the MessagePack formatter writes serialized
//  bytes with zero intermediate copies.
//
//  Each Advance() immediately publishes bytes to the peer, so the deserializer
//  can start as soon as the first bytes arrive — no need to wait for FlushAsync.
//  FlushAsync is therefore a synchronous no-op.
internal sealed unsafe class SpscRingPipeWriter : PipeWriter
{
    private readonly SpscSharedMemory       _shm;
    private readonly SingletonMemoryManager _mgr = new();
    private bool _canceled;
    private bool _completed;

    internal SpscRingPipeWriter(SpscSharedMemory shm) => _shm = shm;

    public override Span<byte> GetSpan(int sizeHint = 0)
    {
        var span = _shm.GetWriteSpan(CancellationToken.None);
        _mgr.Set((byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(span)), span.Length);
        return span;
    }

    public override Memory<byte> GetMemory(int sizeHint = 0)
    {
        GetSpan(sizeHint);   // sync _mgr pointer with current ring-buffer position
        return _mgr.Memory;
    }

    // Publish immediately: allows the peer to begin deserializing before
    // FlushAsync, and prevents deadlocks when the message body spans multiple
    // GetSpan / Advance rounds (unlikely with a 4 MiB buffer but correct regardless).
    public override void Advance(int bytes) => _shm.CommitWrite(bytes);

    // Synchronous no-op: all data is already visible to the reader via Advance.
    public override ValueTask<FlushResult> FlushAsync(CancellationToken ct = default)
    {
        bool c = _canceled; _canceled = false;
        return new ValueTask<FlushResult>(new FlushResult(c, _completed));
    }

    public override void CancelPendingFlush() => _canceled = true;

    public override void Complete(Exception? exception = null)
    {
        _completed = true;
        _shm.MarkWriterClosed();
    }

    // ── Helper: a single reusable MemoryManager that wraps a native pointer ──
    //
    // Reuse is safe because the IBufferWriter<byte> contract forbids holding a
    // reference to the returned Memory<byte> past the next Advance() call.
    private sealed class SingletonMemoryManager : MemoryManager<byte>
    {
        private byte* _ptr;
        private int   _len;

        public void Set(byte* ptr, int len) { _ptr = ptr; _len = len; }

        public override Span<byte>   GetSpan()                  => new(_ptr, _len);
        protected override void      Dispose(bool disposing)     { }
        public override MemoryHandle Pin(int elementIndex = 0)  => new(_ptr + elementIndex);
        public override void         Unpin()                     { }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
//  3. SpscDuplexPipe  –  IDuplexPipe over two SpscSharedMemory channels
// ─────────────────────────────────────────────────────────────────────────────
//
//  Output (send):  SpscRingPipeWriter → ring buffer. Zero-copy.
//  Input  (recv):  A dedicated background thread reads from the ring buffer
//                  (with spin-wait for low latency) and feeds a Pipe whose
//                  PipeReader is exposed as Input.  One memcpy per received
//                  chunk, but no per-message Task.Run allocation.
internal sealed class SpscDuplexPipe : IDuplexPipe, IDisposable
{
    private readonly SpscSharedMemory        _writeCh;
    private readonly SpscSharedMemory        _readCh;
    private readonly Pipe                    _inbound;
    private readonly Thread                  _pump;
    private readonly CancellationTokenSource _cts = new();

    public PipeWriter Output { get; }
    public PipeReader Input  => _inbound.Reader;

    public SpscDuplexPipe(SpscSharedMemory writeCh, SpscSharedMemory readCh)
    {
        _writeCh = writeCh;
        _readCh  = readCh;
        Output   = new SpscRingPipeWriter(writeCh);
        _inbound = new Pipe(new PipeOptions(
            minimumSegmentSize:    4096,
            pauseWriterThreshold:  1 * 1024 * 1024,
            resumeWriterThreshold: 512 * 1024,
            useSynchronizationContext: false));

        _pump = new Thread(PumpLoop) { IsBackground = true, Name = "SpscReadPump" };
        _pump.Start();
    }

    // ── Background pump thread ────────────────────────────────────────────────
    //
    // Runs once per SpscDuplexPipe (not per message), so there is no thread-pool
    // allocation overhead on the hot path.  The ring-buffer Read() call already
    // contains the spin-then-event wait, so this thread idles efficiently.
    private void PumpLoop()
    {
        var ct     = _cts.Token;
        var writer = _inbound.Writer;
        try
        {
            while (true)
            {
                // Borrow a Pipe-owned buffer and read ring-buffer bytes into it.
                // Pipe uses ArrayPool internally, so TryGetArray succeeds on the
                // fast path and no extra allocation occurs.
                Memory<byte> mem = writer.GetMemory(1);
                int n = ReadIntoMemory(_readCh, mem, ct);
                if (n == 0) break;                    // EOF
                writer.Advance(n);

                ValueTask<FlushResult> flush = writer.FlushAsync(ct);
                if (!flush.IsCompletedSuccessfully)
                    flush.AsTask().Wait(ct);          // honour back-pressure
            }
            writer.Complete();
        }
        catch (OperationCanceledException) { writer.Complete(); }
        catch (Exception ex)               { writer.Complete(ex); }
    }

    private static int ReadIntoMemory(SpscSharedMemory shm, Memory<byte> dst, CancellationToken ct)
    {
        if (MemoryMarshal.TryGetArray((ReadOnlyMemory<byte>)dst, out ArraySegment<byte> seg))
            return shm.Read(seg.Array!.AsSpan(seg.Offset, seg.Count), ct);

        // Uncommon fallback (non-array-backed Memory from the Pipe).
        byte[] tmp = ArrayPool<byte>.Shared.Rent(dst.Length);
        try
        {
            int n = shm.Read(tmp.AsSpan(0, dst.Length), ct);
            tmp.AsMemory(0, n).CopyTo(dst);
            return n;
        }
        finally { ArrayPool<byte>.Shared.Return(tmp); }
    }


    // ── IDisposable ───────────────────────────────────────────────────────────

    public void Dispose()
    {
        _cts.Cancel();
        _writeCh.MarkWriterClosed();  // unblock any spinning pump on the remote side
        _pump.Join(TimeSpan.FromSeconds(2));
        _cts.Dispose();
        _writeCh.Dispose();
        _readCh.Dispose();
    }
}

// ─────────────────────────────────────────────────────────────────────────────
//  4. SpscSharedMemoryStream  –  Stream wrapper for the MultiplexingStream path
// ─────────────────────────────────────────────────────────────────────────────
//
//  When MultiplexingStream wraps SpscDuplexPipe via PipeExtensions.AsStream(), it
//  creates a 4-level async chain (MuxStream → PipeStream → Pipe → pump thread).
//  This direct Stream implementation cuts that to 2 levels:
//
//    MultiplexingStream.ReadLoop [async Task]
//      → SpscSharedMemoryStream.ReadAsync [Task.Run + spin-wait Read]
//        → ring buffer
//
//  Read:  Task.Run (one thread-pool hop) + SpscSharedMemory.Read (spin-wait).
//         One memcpy; no intermediate Pipe, no pump thread.
//  Write: fully synchronous – the ring buffer is nearly always ready at RPC
//         message sizes, so WriteAsync returns a completed ValueTask.
internal sealed class SpscSharedMemoryStream : Stream
{
    private readonly SpscSharedMemory _readSide;
    private readonly SpscSharedMemory _writeSide;

    public SpscSharedMemoryStream(SpscSharedMemory writeSide, SpscSharedMemory readSide)
    {
        _writeSide = writeSide;
        _readSide  = readSide;
    }

    public override bool CanRead  => true;
    public override bool CanWrite => true;
    public override bool CanSeek  => false;
    public override long Length   => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    // ── Reads: Task.Run + spin-wait ───────────────────────────────────────────

    public override int Read(byte[] buffer, int offset, int count)
        => _readSide.Read(buffer.AsSpan(offset, count), CancellationToken.None);

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken ct)
        => Task.Run(() => _readSide.Read(buffer.AsSpan(offset, count), ct), ct);

    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
    {
        if (MemoryMarshal.TryGetArray((ReadOnlyMemory<byte>)buffer, out ArraySegment<byte> seg))
            return new(Task.Run(() => _readSide.Read(seg.Array!.AsSpan(seg.Offset, seg.Count), ct), ct));

        // Non-array-backed Memory: rent a temp buffer (uncommon with MultiplexingStream).
        return new(Task.Run(() =>
        {
            byte[] tmp = ArrayPool<byte>.Shared.Rent(buffer.Length);
            try
            {
                int n = _readSide.Read(tmp.AsSpan(0, buffer.Length), ct);
                tmp.AsMemory(0, n).CopyTo(buffer);
                return n;
            }
            finally { ArrayPool<byte>.Shared.Return(tmp); }
        }, ct));
    }

    // ── Writes: synchronous (ring buffer write never blocks at RPC sizes) ─────
    //
    // The ring buffer is 4 MiB; MultiplexingStream frames are tiny in comparison.
    // Writing synchronously eliminates any thread-pool allocation on the write path.

    public override void Write(byte[] buffer, int offset, int count)
        => WriteSpan(buffer.AsSpan(offset, count));

    public override void Write(ReadOnlySpan<byte> buffer) => WriteSpan(buffer);

    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default)
    {
        WriteSpan(buffer.Span);
        return default;
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken ct)
    {
        WriteSpan(buffer.AsSpan(offset, count));
        return Task.CompletedTask;
    }

    private void WriteSpan(ReadOnlySpan<byte> src)
    {
        while (!src.IsEmpty)
        {
            Span<byte> dst   = _writeSide.GetWriteSpan(CancellationToken.None);
            int        chunk = Math.Min(src.Length, dst.Length);
            src[..chunk].CopyTo(dst);
            _writeSide.CommitWrite(chunk);
            src = src[chunk..];
        }
    }

    public override void Flush() { }

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value)                 => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _writeSide.MarkWriterClosed();
            _writeSide.Dispose();
            _readSide.Dispose();
        }
        base.Dispose(disposing);
    }
}
