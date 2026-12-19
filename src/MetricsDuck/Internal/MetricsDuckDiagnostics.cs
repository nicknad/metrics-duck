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

    private MetricsDuckEventSource()
    {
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
}
