namespace MetricsDuck;

/// <summary>
/// Snapshot of the exporter's current staging and lifecycle state.
/// </summary>
/// <param name="StagedRows">Number of metric rows currently staged in memory.</param>
/// <param name="StagedBytes">Estimated size, in bytes, of the staged metrics payload.</param>
/// <param name="IsFaulted">
/// <see langword="true"/> when a rollback or salvage cleanup failure left the staging store in a
/// faulted state that rejects further staging or publication.
/// </param>
/// <param name="IsFinalized"><see langword="true"/> once the exporter has completed finalization.</param>
/// <param name="FinalFlushSucceeded">
/// <see langword="true"/> when finalization completed and the final flush succeeded; remains
/// <see langword="false"/> before finalization or when the final flush failed.
/// </param>
/// <param name="LastFailure">
/// The most recent recorded export, flush, maintenance, or lifecycle failure, or <see langword="null"/>
/// when no operation has failed.
/// </param>
public sealed record DuckDbMetricExporterStatus(
    int StagedRows,
    long StagedBytes,
    bool IsFaulted,
    bool IsFinalized,
    bool FinalFlushSucceeded,
    DuckDbMetricFailure? LastFailure);

/// <summary>
/// Structured description of a failure recorded by <see cref="DuckDbMetricExporter"/>.
/// </summary>
/// <param name="Operation">The operation that failed, such as <c>Export</c>, <c>ForceFlush</c>, or <c>Dispose</c>.</param>
/// <param name="Context">A short machine-readable phase or reason identifier for the failure.</param>
/// <param name="ExceptionType">The full name of the original exception type.</param>
/// <param name="ExceptionMessage">The original exception message.</param>
/// <param name="OccurredAtUtc">UTC timestamp when the failure was recorded.</param>
public sealed record DuckDbMetricFailure(
    string Operation,
    string Context,
    string ExceptionType,
    string ExceptionMessage,
    DateTimeOffset OccurredAtUtc);

/// <summary>
/// Result of a manual maintenance pass started through
/// <see cref="DuckDbMetricExporter.RunMaintenanceOnce(CancellationToken)"/>.
/// </summary>
/// <param name="CompactedGroups">Number of compaction groups successfully rewritten.</param>
/// <param name="RemovedPartitions">Number of expired partition directories deleted.</param>
/// <param name="RestoredFragments">Number of interrupted-compaction fragments restored.</param>
/// <param name="Canceled"><see langword="true"/> when the maintenance cancellation token was signaled.</param>
/// <param name="Error">
/// The unexpected failure that stopped the maintenance pass, or <see langword="null"/> when the pass
/// completed or was canceled without an unhandled error.
/// </param>
public sealed record DuckDbMetricMaintenanceResult(
    int CompactedGroups,
    int RemovedPartitions,
    int RestoredFragments,
    bool Canceled,
    DuckDbMetricFailure? Error);
