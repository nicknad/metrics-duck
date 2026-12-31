using System.Diagnostics.Tracing;

namespace MetricsDuck.Internal;

/// <summary>
/// Recorded failure information kept for diagnostics and tests. The original exception is preserved
/// together with the operation and short context that produced it.
/// </summary>
internal sealed record FailureInfo(string Operation, string Context, Exception Exception, DateTimeOffset OccurredAtUtc)
{
    public static FailureInfo Create(string operation, string context, Exception exception)
    {
        return new FailureInfo(operation, context, exception, DateTimeOffset.UtcNow);
    }

    public DuckDbMetricFailure ToPublic()
    {
        return new DuckDbMetricFailure(
            this.Operation,
            this.Context,
            TypeName(this.Exception),
            this.Exception.Message,
            this.OccurredAtUtc);
    }

    public static string TypeName(Exception exception)
    {
        return exception.GetType().FullName ?? exception.GetType().Name;
    }
}

/// <summary>
/// Operator-observable diagnostics for metric staging, flushing, and exporter lifecycle failures.
/// Event payloads are documented in README.md ("Diagnostics and failure handling").
/// </summary>
[EventSource(Name = "MetricsDuck")]
internal sealed class MetricsDuckEventSource : EventSource
{
    public static readonly MetricsDuckEventSource Log = new();

    // EventCounter is polling-only on modern runtimes (WriteMetric publishes the current
    // value; framework/other tooling derives rates), so totals are owned Interlocked fields
    // published at the existing cold increment sites. With no listener attached WriteMetric
    // is a fast no-op and the owned-field increment is the only cost.
    // EventCounter fields must be created against this source; the totals and increment
    // helpers live in MetricsDuckCounters because EventSource treats every additional
    // method on a derived type as an event method (auto-assigned IDs collide with the
    // declared events and command processing fails with a duplicate-ID error).
    private readonly EventCounter exportsTotalCounter;
    private readonly EventCounter rejectedBatchesTotalCounter;
    private readonly EventCounter rejectedRowsTotalCounter;
    private readonly EventCounter flushFailuresTotalCounter;
    private readonly EventCounter overflowRowsTotalCounter;
    private readonly EventCounter stagedRowsCounter;
    private readonly EventCounter stagedBytesCounter;

    private MetricsDuckEventSource()
    {
        this.exportsTotalCounter = new EventCounter("exports_total", this) { DisplayName = "Exports Total" };
        this.rejectedBatchesTotalCounter = new EventCounter("rejected_batches_total", this) { DisplayName = "Rejected Batches Total" };
        this.rejectedRowsTotalCounter = new EventCounter("rejected_rows_total", this) { DisplayName = "Rejected Rows Total" };
        this.flushFailuresTotalCounter = new EventCounter("flush_failures_total", this) { DisplayName = "Flush Failures Total" };
        this.overflowRowsTotalCounter = new EventCounter("overflow_rows_total", this) { DisplayName = "Overflow Rows Total" };
        this.stagedRowsCounter = new EventCounter("staged_rows", this) { DisplayName = "Staged Rows" };
        this.stagedBytesCounter = new EventCounter("staged_bytes", this) { DisplayName = "Staged Bytes" };
        MetricsDuckCounters.Attach(
            this.exportsTotalCounter,
            this.rejectedBatchesTotalCounter,
            this.rejectedRowsTotalCounter,
            this.flushFailuresTotalCounter,
            this.overflowRowsTotalCounter,
            this.stagedRowsCounter,
            this.stagedBytesCounter);
    }

    [Event(
        1,
        Level = EventLevel.Error,
        Message = "MetricsDuck flush failed: operation={0} context={1} exception={2}: {3} stagedRows={4} stagedBytes={5} storeFaulted={6}")]
    public void FlushFailed(
        string operation,
        string context,
        string exceptionType,
        string exceptionMessage,
        long stagedRows,
        long stagedBytes,
        bool storeFaulted)
    {
        this.WriteEvent(1, operation, context, exceptionType, exceptionMessage, stagedRows, stagedBytes, storeFaulted);
    }

    [Event(
        2,
        Level = EventLevel.Warning,
        Message = "MetricsDuck flush timed out or was canceled: operation={0} context={1} exception={2}: {3} stagedRows={4} stagedBytes={5}")]
    public void FlushTimedOut(
        string operation,
        string context,
        string exceptionType,
        string exceptionMessage,
        long stagedRows,
        long stagedBytes)
    {
        this.WriteEvent(2, operation, context, exceptionType, exceptionMessage, stagedRows, stagedBytes);
    }

    [Event(
        3,
        Level = EventLevel.Error,
        Message = "MetricsDuck cleanup failed while handling a flush failure: operation={0} primary={1}: {2} cleanup={3}: {4} retainedPartitions={5} stagedRows={6} stagedBytes={7}; store is faulted")]
    public void CleanupFailed(
        string operation,
        string primaryExceptionType,
        string primaryExceptionMessage,
        string cleanupExceptionType,
        string cleanupExceptionMessage,
        int retainedPartitions,
        long stagedRows,
        long stagedBytes)
    {
        this.WriteEvent(
            3,
            operation,
            primaryExceptionType,
            primaryExceptionMessage,
            cleanupExceptionType,
            cleanupExceptionMessage,
            retainedPartitions,
            stagedRows,
            stagedBytes);
    }

    [Event(
        4,
        Level = EventLevel.Error,
        Message = "MetricsDuck exporter operation failed: operation={0} context={1} exception={2}: {3} stagedRows={4} stagedBytes={5} storeFinalized={6}")]
    public void OperationFailed(
        string operation,
        string context,
        string exceptionType,
        string exceptionMessage,
        long stagedRows,
        long stagedBytes,
        bool storeFinalized)
    {
        this.WriteEvent(4, operation, context, exceptionType, exceptionMessage, stagedRows, stagedBytes, storeFinalized);
    }

    [Event(
        5,
        Level = EventLevel.Error,
        Message = "MetricsDuck Dispose failed to finalize and abandoned staged rows: exception={0}: {1} stagedRows={2} stagedBytes={3} storeFaulted={4} storeReleased={5} releaseException={6}: {7}")]
    public void DisposeFailed(
        string exceptionType,
        string exceptionMessage,
        long stagedRows,
        long stagedBytes,
        bool storeFaulted,
        bool storeReleased,
        string releaseExceptionType,
        string releaseExceptionMessage)
    {
        this.WriteEvent(
            5,
            exceptionType,
            exceptionMessage,
            stagedRows,
            stagedBytes,
            storeFaulted,
            storeReleased,
            releaseExceptionType,
            releaseExceptionMessage);
    }

    [Event(
        6,
        Level = EventLevel.Warning,
        Message = "MetricsDuck export rejected batch due to staging backpressure: operation={0} context={1} reason={2} batchRows={3} batchBytes={4} stagedRows={5} stagedBytes={6}")]
    public void ExportBackpressure(
        string operation,
        string context,
        string reason,
        long batchRows,
        long batchBytes,
        long stagedRows,
        long stagedBytes)
    {
        this.WriteEvent(6, operation, context, reason, batchRows, batchBytes, stagedRows, stagedBytes);
    }

    [Event(
        7,
        Level = EventLevel.Error,
        Message = "MetricsDuck maintenance failed: operation={0} context={1} exception={2}: {3}")]
    public void MaintenanceFailed(
        string operation,
        string context,
        string exceptionType,
        string exceptionMessage)
    {
        this.WriteEvent(7, operation, context, exceptionType, exceptionMessage);
    }

    [Event(
        8,
        Level = EventLevel.Warning,
        Message = "MetricsDuck exporter idle: dataDirectory={0} temporality={1} meterCount={2} meters={3} idleMilliseconds={4}")]
    public void ExporterIdle(
        string dataDirectory,
        string temporality,
        int meterCount,
        string meterNames,
        long idleMilliseconds)
    {
        this.WriteEvent(8, dataDirectory, temporality, meterCount, meterNames, idleMilliseconds);
    }

    [Event(
        9,
        Level = EventLevel.Warning,
        Message = "MetricsDuck staging stuck: dataDirectory={0} stagedRows={1} stagedBytes={2} stagedAgeMilliseconds={3} thresholdMilliseconds={4}")]
    public void StagingStuck(
        string dataDirectory,
        long stagedRows,
        long stagedBytes,
        long stagedAgeMilliseconds,
        long thresholdMilliseconds)
    {
        this.WriteEvent(9, dataDirectory, stagedRows, stagedBytes, stagedAgeMilliseconds, thresholdMilliseconds);
    }
}

/// <summary>
/// Owned totals behind the <see cref="MetricsDuckEventSource"/> counters. EventCounter is
/// polling-only on modern runtimes (<c>WriteMetric</c> publishes the current value;
/// framework/other tooling derives rates), so totals are Interlocked fields here, published
/// at the existing cold increment sites. With no listener attached <c>WriteMetric</c> is a
/// fast no-op and the owned-field increment is the only cost. This type is deliberately not
/// derived from EventSource (see the counter fields on <see cref="MetricsDuckEventSource"/>).
/// </summary>
internal static class MetricsDuckCounters
{
    private static EventCounter? exportsTotalCounter;
    private static EventCounter? rejectedBatchesTotalCounter;
    private static EventCounter? rejectedRowsTotalCounter;
    private static EventCounter? flushFailuresTotalCounter;
    private static EventCounter? overflowRowsTotalCounter;
    private static EventCounter? stagedRowsCounter;
    private static EventCounter? stagedBytesCounter;

    private static long exportsTotal;
    private static long rejectedBatchesTotal;
    private static long rejectedRowsTotal;
    private static long flushFailuresTotal;
    private static long overflowRowsTotal;

    internal static long ExportsTotal => Volatile.Read(ref exportsTotal);

    internal static long RejectedBatchesTotal => Volatile.Read(ref rejectedBatchesTotal);

    internal static long RejectedRowsTotal => Volatile.Read(ref rejectedRowsTotal);

    internal static long FlushFailuresTotal => Volatile.Read(ref flushFailuresTotal);

    internal static long OverflowRowsTotal => Volatile.Read(ref overflowRowsTotal);

    internal static void Attach(
        EventCounter exportsTotal,
        EventCounter rejectedBatchesTotal,
        EventCounter rejectedRowsTotal,
        EventCounter flushFailuresTotal,
        EventCounter overflowRowsTotal,
        EventCounter stagedRows,
        EventCounter stagedBytes)
    {
        exportsTotalCounter = exportsTotal;
        rejectedBatchesTotalCounter = rejectedBatchesTotal;
        rejectedRowsTotalCounter = rejectedRowsTotal;
        flushFailuresTotalCounter = flushFailuresTotal;
        overflowRowsTotalCounter = overflowRowsTotal;
        stagedRowsCounter = stagedRows;
        stagedBytesCounter = stagedBytes;
    }

    // Totals are computed before the null-conditional WriteMetric: counters are attached only
    // when MetricsDuckEventSource.Log is first created, and counter?.WriteMetric(total) must
    // never suppress the owned-field increment for early (pre-attach) increments.
    internal static void IncrementExports()
    {
        var total = Interlocked.Increment(ref exportsTotal);
        exportsTotalCounter?.WriteMetric(total);
    }

    internal static void IncrementRejectedBatch(long batchRows)
    {
        var batches = Interlocked.Increment(ref rejectedBatchesTotal);
        var rows = Interlocked.Add(ref rejectedRowsTotal, batchRows);
        rejectedBatchesTotalCounter?.WriteMetric(batches);
        rejectedRowsTotalCounter?.WriteMetric(rows);
    }

    internal static void IncrementFlushFailure()
    {
        var total = Interlocked.Increment(ref flushFailuresTotal);
        flushFailuresTotalCounter?.WriteMetric(total);
    }

    internal static void IncrementOverflowRows(long count)
    {
        if (count > 0)
        {
            var total = Interlocked.Add(ref overflowRowsTotal, count);
            overflowRowsTotalCounter?.WriteMetric(total);
        }
    }

    internal static void WriteStagedGauges(long stagedRows, long stagedBytes)
    {
        stagedRowsCounter?.WriteMetric(stagedRows);
        stagedBytesCounter?.WriteMetric(stagedBytes);
    }
}
