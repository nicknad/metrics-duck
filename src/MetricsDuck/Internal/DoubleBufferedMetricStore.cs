using System.Runtime.ExceptionServices;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace MetricsDuck.Internal;

/// <summary>
/// Experiment-only double-buffered staging store. The active child store appends rows and seals
/// when a flush is due; a serialized background worker flushes and disposes sealed stores while
/// the replacement child store accepts the next export. All children share the publication gate.
/// </summary>
#pragma warning disable IDISP003 // Child stores are owned by the flush queue/worker; the active child is sealed and disposed after drain.
internal sealed class DoubleBufferedMetricStore : IMetricStagingStore
{
    // Each sealed buffer is a full in-memory DuckDB store (~11 MiB and ~79 threads
    // measured per empty store), so the pending count needs its own bound in
    // addition to the row/byte bounds.
    private const int MaxPendingSealedBuffers = 8;

#pragma warning disable MA0158 // Monitor.Wait/PulseAll coordinate pending background flushes; System.Threading.Lock has no wait/pulse.
    private readonly object gate = new();
#pragma warning restore MA0158
    private readonly object fileGate = new();
    private readonly DuckDbMetricExporterOptions options;
    private readonly ILogger logger;
    private readonly DataDirectoryWriterLock writerLock;
    private readonly Channel<SealedBuffer> queue = Channel.CreateUnbounded<SealedBuffer>();
    private readonly Task workerTask;
    private readonly List<DuckDbMetricStore> retainedFailedStores = [];
    private DuckDbMetricStore active;
    private int pendingCount;
    private long pendingRows;
    private long pendingBytes;
    private long failedRows;
    private long failedBytes;
    private FailureInfo? workerFailure;
    private FailureInfo? lastFailure;
    private bool disposed;
    private bool acceptanceClosed;

    public DoubleBufferedMetricStore(
        DuckDbMetricExporterOptions options,
        ILogger logger,
        DataDirectoryWriterLock writerLock)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(writerLock);

        this.options = options;
        this.logger = logger;
        this.writerLock = writerLock;
        this.active = this.CreateStore();
        this.workerTask = Task.Run(this.WorkerLoopAsync);
    }

    public object FileGate => this.fileGate;

    public FailureInfo? LastFailure => Volatile.Read(ref this.workerFailure) ?? Volatile.Read(ref this.lastFailure) ?? Volatile.Read(ref this.active).LastFailure;

    public bool IsFaulted => Volatile.Read(ref this.workerFailure) is not null || Volatile.Read(ref this.active).IsFaulted;

    public bool IsDisposed => Volatile.Read(ref this.active).IsDisposed && this.disposed;

    public int StagedRowCount
    {
        get
        {
            lock (this.gate)
            {
                return checked(this.active.StagedRowCount + (int)this.pendingRows + (int)this.failedRows);
            }
        }
    }

    public long StagedBytes
    {
        get
        {
            lock (this.gate)
            {
                return this.active.StagedBytes + this.pendingBytes + this.failedBytes;
            }
        }
    }

    public int StagedRowCountSnapshot
    {
        get
        {
            var current = Volatile.Read(ref this.active);
            return checked(current.StagedRowCountSnapshot + (int)Volatile.Read(ref this.pendingRows) + (int)Volatile.Read(ref this.failedRows));
        }
    }

    public long StagedBytesSnapshot
    {
        get
        {
            var current = Volatile.Read(ref this.active);
            return current.StagedBytesSnapshot + Volatile.Read(ref this.pendingBytes) + Volatile.Read(ref this.failedBytes);
        }
    }

    // Diagnostics snapshot from the active child only; sealed buffers drain through the worker
    // and are not tracked by age in this experiment-only store.
    public long FirstStagedAtTicksSnapshot => Volatile.Read(ref this.active).FirstStagedAtTicksSnapshot;

    public StageStatus StageAndMaybeFlush(MetricBatch batch, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(batch);

        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed || this.acceptanceClosed, this);
            this.ThrowIfWorkerFaultedLocked();

            while (true)
            {
                if (!batch.IsEmpty && this.ExceedsGlobalBoundsLocked(batch))
                {
                    // The active child's own caps are not enough: pending sealed and
                    // retained failed buffers count against the same global bounds.
                    // Sealing does not reduce the global total, but it frees the active
                    // child so the worker can drain toward headroom; if the batch still
                    // does not fit with an empty active child, apply backpressure.
                    if (this.active.StagedRowCountSnapshot > 0)
                    {
                        this.SealActiveLocked();
                        continue;
                    }

                    return StageStatus.Backpressure;
                }

                var status = this.active.StageAndMaybeFlush(batch, now);
                switch (status)
                {
                    case StageStatus.Success:
                        return StageStatus.Success;
                    case StageStatus.Backpressure:
                        return StageStatus.Backpressure;
                    case StageStatus.StagedFlushRequested:
                        this.SealActiveLocked();
                        return StageStatus.Success;
                    case StageStatus.FlushRequested:
                        this.SealActiveLocked();
                        continue;
                    default:
                        throw new InvalidOperationException($"Unexpected staging status {status}.");
                }
            }
        }
    }

    public bool TryFlush(int timeoutMilliseconds)
    {
        var deadline = Deadline.FromTimeoutMilliseconds(timeoutMilliseconds);
        if (!Monitor.TryEnter(this.gate, deadline.RemainingMilliseconds))
        {
            this.RecordNonFatalFailure(
                "TryFlush",
                "staging-gate-timeout",
                new TimeoutException("Timed out waiting for the off-thread staging gate."),
                isTimeout: true);
            return false;
        }

        try
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            this.ThrowIfWorkerFaultedLocked();
            if (!this.WaitForPendingLocked(deadline))
            {
                this.RecordNonFatalFailure(
                    "TryFlush",
                    "pending-flush-timeout",
                    new TimeoutException("Timed out waiting for pending background flushes."),
                    isTimeout: true);
                return false;
            }

            return this.active.TryFlush(deadline.RemainingMilliseconds);
        }
        finally
        {
            Monitor.Exit(this.gate);
        }
    }

    public bool TryFlushAndDispose(int timeoutMilliseconds, out bool completed)
    {
        completed = false;
        var deadline = Deadline.FromTimeoutMilliseconds(timeoutMilliseconds);
        if (!Monitor.TryEnter(this.gate, deadline.RemainingMilliseconds))
        {
            this.RecordNonFatalFailure(
                "TryFlushAndDispose",
                "staging-gate-timeout",
                new TimeoutException("Timed out waiting for the off-thread staging gate."),
                isTimeout: true);
            return false;
        }

        try
        {
            if (this.disposed)
            {
                completed = true;
                return true;
            }

            this.ThrowIfWorkerFaultedLocked();
            if (!this.WaitForPendingLocked(deadline))
            {
                this.RecordNonFatalFailure(
                    "TryFlushAndDispose",
                    "pending-flush-timeout",
                    new TimeoutException("Timed out waiting for pending background flushes."),
                    isTimeout: true);
                return false;
            }

            var success = this.active.TryFlushAndDispose(deadline.RemainingMilliseconds, out var activeCompleted);
            if (!activeCompleted)
            {
                return false;
            }

            this.disposed = true;
            completed = true;
            _ = this.queue.Writer.TryComplete();
            return success;
        }
        finally
        {
            Monitor.Exit(this.gate);
        }
    }

    public void CloseForTerminalDispose(out long stagedRows, out long stagedBytes, out bool storeFaulted)
    {
        lock (this.gate)
        {
            this.acceptanceClosed = true;
            _ = this.queue.Writer.TryComplete();
        }

        // Join outside the gate so the worker can finish publishing queued buffers and
        // settle its counters before the snapshot; otherwise rows published after the
        // snapshot would be misreported as abandoned (and failed buffers already
        // decremented out of pending would vanish from the counts).
        this.JoinWorker();

        lock (this.gate)
        {
            stagedRows = this.active.StagedRowCountSnapshot + this.pendingRows + this.failedRows;
            stagedBytes = this.active.StagedBytesSnapshot + this.pendingBytes + this.failedBytes;
            storeFaulted = this.workerFailure is not null || this.active.IsFaulted;
        }
    }

    public void Dispose()
    {
        lock (this.gate)
        {
            if (this.disposed)
            {
                return;
            }

            this.disposed = true;
            this.acceptanceClosed = true;
            _ = this.queue.Writer.TryComplete();
        }

        // Drain the worker before releasing any child store or (via the exporter) the
        // writer lock, so no background flush can publish after disposal. The join must
        // happen outside the gate: the worker needs it to settle its counters.
        this.JoinWorker();

        Exception? firstError = null;

        // Defensive drain: if the worker exited early, any buffers still queued in
        // the channel must still be released instead of leaking their connections.
        while (this.queue.Reader.TryRead(out var leftover))
        {
            try
            {
                leftover.Store.Dispose();
            }
            catch (Exception ex)
            {
                firstError ??= ex;
            }
        }

        DuckDbMetricStore activeToDispose;
        List<DuckDbMetricStore> failedToDispose;
        lock (this.gate)
        {
            activeToDispose = this.active;
            failedToDispose = [.. this.retainedFailedStores];
            this.retainedFailedStores.Clear();
        }
        foreach (var child in failedToDispose)
        {
            try
            {
                child.Dispose();
            }
            catch (Exception ex)
            {
                firstError ??= ex;
            }
        }

        try
        {
            activeToDispose.Dispose();
        }
        catch (Exception ex)
        {
            firstError ??= ex;
        }

        if (firstError is not null)
        {
            ExceptionDispatchInfo.Capture(firstError).Throw();
        }
    }

    private bool ExceedsGlobalBoundsLocked(MetricBatch batch)
    {
        var stagedRows = (long)this.active.StagedRowCountSnapshot + this.pendingRows + this.failedRows;
        var stagedBytes = this.active.StagedBytesSnapshot + this.pendingBytes + this.failedBytes;
        return stagedRows + batch.TotalRows > this.options.MaxStagedRows
            || stagedBytes + batch.EstimatedBytes > this.options.MaxStagedBytes
            || this.pendingCount + this.retainedFailedStores.Count >= MaxPendingSealedBuffers;
    }

    private DuckDbMetricStore CreateStore()
    {
        return new DuckDbMetricStore(
            this.options,
            this.logger,
            this.writerLock,
            sharedFileGate: this.fileGate,
            deferFlush: true);
    }

    private void SealActiveLocked()
    {
        var outgoing = this.active;
        var rows = outgoing.StagedRowCountSnapshot;
        var bytes = outgoing.StagedBytesSnapshot;
        if (rows == 0 && bytes == 0)
        {
            return;
        }

        var replacement = this.CreateStore();
        this.active = replacement;
        this.pendingRows += rows;
        this.pendingBytes += bytes;
        this.pendingCount++;
        if (!this.queue.Writer.TryWrite(new SealedBuffer(outgoing, rows, bytes)))
        {
            this.pendingRows -= rows;
            this.pendingBytes -= bytes;
            this.pendingCount--;
            outgoing.Dispose();
            throw new InvalidOperationException("Off-thread flush queue is no longer accepting work.");
        }
    }

    private void ThrowIfWorkerFaultedLocked()
    {
        if (this.workerFailure is { } failure)
        {
            ExceptionDispatchInfo.Capture(failure.Exception).Throw();
        }
    }

    private bool WaitForPendingLocked(Deadline deadline)
    {
        while (this.pendingCount > 0)
        {
            this.ThrowIfWorkerFaultedLocked();

            // Timeout.Infinite (-1) is a wait-forever sentinel, not an expired deadline.
            if (deadline.IsInfinite)
            {
                _ = Monitor.Wait(this.gate, Timeout.Infinite);
                continue;
            }

            var remaining = deadline.RemainingMilliseconds;
            if (remaining <= 0)
            {
                return false;
            }

            _ = Monitor.Wait(this.gate, remaining);
        }

        this.ThrowIfWorkerFaultedLocked();
        return true;
    }

    private async Task WorkerLoopAsync()
    {
        try
        {
            await foreach (var item in this.queue.Reader.ReadAllAsync().ConfigureAwait(false))
            {
                Exception? flushFailure = null;
                try
                {
                    item.Store.Flush();
                }
                catch (Exception ex)
                {
                    flushFailure = ex;
                }

                // A dispose failure after a successful flush leaves the rows durable, so
                // it is recorded as a secondary failure instead of faulting the store.
                Exception? disposeFailure = null;
                if (flushFailure is null)
                {
                    try
                    {
                        item.Store.Dispose();
                    }
                    catch (Exception ex)
                    {
                        disposeFailure = ex;
                    }
                }

                var latchFailure = false;
                lock (this.gate)
                {
                    if (flushFailure is not null)
                    {
                        if (this.workerFailure is null)
                        {
                            this.workerFailure = FailureInfo.Create("OffThreadFlush", "background-flush-failed", flushFailure);
                            latchFailure = true;
                        }

                        // Retain the failed buffer (with its rows counted in failedRows)
                        // instead of disposing it, so terminal accounting still includes
                        // the unflushed rows. Dispose releases it after the drain.
                        this.retainedFailedStores.Add(item.Store);
                        Volatile.Write(ref this.failedRows, this.failedRows + item.Rows);
                        Volatile.Write(ref this.failedBytes, this.failedBytes + item.Bytes);
                    }

                    this.pendingCount--;
                    this.pendingRows -= item.Rows;
                    this.pendingBytes -= item.Bytes;
                    Monitor.PulseAll(this.gate);
                }

                if (latchFailure)
                {
                    // Diagnostics must never kill the worker loop or strand queued
                    // buffers behind a throwing logger.
                    try
                    {
                        this.logger.LogError(flushFailure, "MetricsDuck background flush failed.");
                    }
                    catch (Exception)
                    {
                        // Best-effort logging only; the failure is already latched above.
                    }
                }

                if (disposeFailure is not null)
                {
                    this.RecordNonFatalFailure("OffThreadFlush", "dispose-failed", disposeFailure, isTimeout: false);
                }
            }
        }
        catch (Exception ex)
        {
            var latchFailure = false;
            lock (this.gate)
            {
                if (this.workerFailure is null)
                {
                    this.workerFailure = FailureInfo.Create("OffThreadFlush", "worker-failed", ex);
                    latchFailure = true;
                }

                Monitor.PulseAll(this.gate);
            }

            if (latchFailure)
            {
                try
                {
                    this.logger.LogError(ex, "MetricsDuck off-thread flush worker failed.");
                }
                catch (Exception)
                {
                    // Best-effort logging only; the failure is already latched above.
                }
            }
        }
    }

    private void JoinWorker()
    {
        try
        {
            this.workerTask.Wait();
        }
        catch (AggregateException)
        {
            // The loop records its own failures; a faulted worker has still stopped.
        }
    }

    private void RecordNonFatalFailure(string operation, string context, Exception exception, bool isTimeout)
    {
        Volatile.Write(ref this.lastFailure, FailureInfo.Create(operation, context, exception));
        if (isTimeout)
        {
            MetricsDuckCounters.IncrementFlushFailure();
            MetricsDuckEventSource.Log.FlushTimedOut(
                operation,
                context,
                FailureInfo.TypeName(exception),
                exception.Message,
                this.StagedRowCountSnapshot,
                this.StagedBytesSnapshot);
            try
            {
                this.logger.LogWarning(
                    exception,
                    "MetricsDuck off-thread flush timed out: operation={Operation} context={Context} exceptionType={ExceptionType} message={ExceptionMessage} stagedRows={StagedRows} stagedBytes={StagedBytes}",
                    operation,
                    context,
                    FailureInfo.TypeName(exception),
                    exception.Message,
                    this.StagedRowCountSnapshot,
                    this.StagedBytesSnapshot);
            }
            catch (Exception)
            {
                // Best-effort logging only; the failure is already recorded above.
                // Callers on exporter threads must never see a logger exception escape.
            }
        }
        else
        {
            try
            {
                this.logger.LogError(
                    exception,
                    "MetricsDuck off-thread flush cleanup failed: operation={Operation} context={Context} exceptionType={ExceptionType} message={ExceptionMessage}",
                    operation,
                    context,
                    FailureInfo.TypeName(exception),
                    exception.Message);
            }
            catch (Exception)
            {
                // Best-effort logging only; the failure is already recorded above.
            }
        }
    }

    private sealed record SealedBuffer(DuckDbMetricStore Store, long Rows, long Bytes);
}
#pragma warning restore IDISP003
