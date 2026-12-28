using System.Globalization;
using MetricsDuck.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using OpenTelemetry;
using OpenTelemetry.Metrics;

namespace MetricsDuck;

/// <summary>
/// Exports OpenTelemetry metric points into a private in-memory DuckDB staging database and flushes
/// immutable, ZSTD-compressed, hive-partitioned Parquet files for lock-free reading by other processes.
/// </summary>
/// <remarks>
/// <para>
/// The exporter is designed to be paired with <see cref="PeriodicExportingMetricReader"/> (or the
/// <see cref="DuckDbMetricExporterExtensions.AddDuckDbExporter(MeterProviderBuilder, Action{DuckDbMetricExporterOptions})"/> convenience method, which creates one).
/// </para>
/// <para>
/// <see cref="Export"/> materializes all metric points synchronously, appends them with DuckDB's appender
/// API, and flushes staged rows to Parquet when the configured age, row, or estimated-byte threshold is
/// reached. <c>ForceFlush</c> and disposal flush pending rows. DuckDB and I/O exceptions are caught
/// and reported as <see cref="ExportResult.Failure"/>; they do not escape into the OpenTelemetry host loop.
/// </para>
/// <para>
/// Timeout scope: a <c>ForceFlush(timeout)</c> deadline covers waiting for the exporter lifecycle lock,
/// staging lock, file-publication gate, and the DuckDB staging-to-Parquet COPY. A shutdown/dispose-through-
/// <c>Shutdown(timeout)</c> deadline covers the same final flush plus cancellation and stopping of
/// background maintenance. If the final flush fails before publication (deadline expiry or a DuckDB/I/O
/// error), the active COPY is interrupted, temporary files are removed, staged rows remain, and
/// <see langword="false"/> is returned with the store left open. A repeated public <c>Shutdown</c> call is
/// a no-op returning <see langword="false"/> per the <c>OpenTelemetry.BaseExporter&lt;T&gt;</c> one-shot
/// contract; <c>ForceFlush</c> can retry the staged flush before finalization, and <c>Dispose()</c> (or
/// provider disposal) retries and finalizes with an infinite deadline. Once all partition files are written,
/// the short publish/truncate commit is allowed to finish. Exports triggered by <see cref="Export"/> itself
/// have no caller-supplied timeout; disposal without a shutdown deadline waits without a timeout.
/// </para>
/// <para>
/// Failures are recorded and surfaced through the internal <c>MetricsDuck</c> <see cref="System.Diagnostics.Tracing.EventSource"/>
/// (see README.md). Export exceptions emit <c>OperationFailed</c> unless the store already emitted
/// the same exception, and backpressure rejections record a reason and emit <c>ExportBackpressure</c>
/// with batch and staged counts. If the infinite-deadline final flush during <c>Dispose()</c> still
/// fails, the failure is recorded and surfaced, then the terminal policy releases the store/connection
/// and abandons its unflushed staged rows instead of leaving the store silently stranded. If another
/// thread finalized successfully (or a concurrent <c>ForceFlush</c> published all staged rows) before
/// that terminal failure is applied, the policy preserves the successful published state instead of
/// clobbering it or reporting abandoned rows.
/// </para>
/// </remarks>
public sealed class DuckDbMetricExporter : BaseExporter<Metric>
{
    private readonly Lock lifecycleGate = new();
    private readonly DuckDbMetricExporterOptions options;
    private readonly IMetricStagingStore store;
    private readonly ParquetMaintenanceService maintenance;
    private readonly ILogger logger;
    private readonly DataDirectoryWriterLock writerLock;
    private FailureInfo? lastFailure;
    private FailureInfo? lastSecondaryFailure;
    private bool disposed;
    private bool storeFinalized;
    private bool finalFlushSucceeded;
    private bool disposeTerminalPolicyApplied;

    /// <summary>
    /// Initializes a new instance of the <see cref="DuckDbMetricExporter"/> class.
    /// </summary>
    /// <param name="options">Exporter options. The options are validated and must specify a data directory.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The options are invalid.</exception>
    /// <exception cref="IOException">
    /// The data directory is already locked by another active exporter/writer, or the directory cannot
    /// be created or written.
    /// </exception>
    public DuckDbMetricExporter(DuckDbMetricExporterOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var snapshot = options.Snapshot();
        snapshot.Validate();

        this.options = snapshot;
        this.logger = snapshot.LoggerFactory?.CreateLogger("MetricsDuck") ?? NullLogger.Instance;
        var dataDirectory = Path.GetFullPath(snapshot.DataDirectory);
        var acquiredWriterLock = DataDirectoryWriterLock.Acquire(dataDirectory);
        IMetricStagingStore? newStagingStore = null;
        ParquetMaintenanceService? newMaintenance = null;
        try
        {
            newStagingStore = snapshot.UseOffThreadFlushExperiment
                ? new DoubleBufferedMetricStore(snapshot, this.logger, acquiredWriterLock)
                : new DuckDbMetricStore(snapshot, this.logger, acquiredWriterLock);
            newMaintenance = new ParquetMaintenanceService(snapshot, newStagingStore.FileGate, this.logger);
            newMaintenance.Start();
            this.store = newStagingStore;
            this.maintenance = newMaintenance;
            this.writerLock = acquiredWriterLock;
        }
        catch
        {
            try
            {
                newMaintenance?.Dispose();
            }
            catch
            {
                // Preserve the constructor failure.
            }

            try
            {
                newStagingStore?.Dispose();
            }
            catch
            {
                // Preserve the constructor failure.
            }

            acquiredWriterLock.Dispose();
            throw;
        }
    }

    internal FailureInfo? LastFailure => Volatile.Read(ref this.lastFailure);

    internal Exception? LastError => this.LastFailure?.Exception;

    internal string? LastErrorOperation => this.LastFailure?.Operation;

    internal FailureInfo? LastSecondaryFailure => Volatile.Read(ref this.lastSecondaryFailure);

    internal bool StoreFinalized
    {
        get
        {
            lock (this.lifecycleGate)
            {
                return this.storeFinalized;
            }
        }
    }

    internal bool StoreDisposed => this.store.IsDisposed;

    internal bool StoreFaulted => this.store.IsFaulted;

    internal int StagedRowCount => this.store.StagedRowCount;

    internal long StagedBytes => this.store.StagedBytes;

    /// <summary>
    /// Returns a non-blocking snapshot of staged rows, bytes, lifecycle state, and the most recent
    /// recorded failure.
    /// </summary>
    /// <returns>The current exporter status.</returns>
    public DuckDbMetricExporterStatus GetStatus()
    {
        var failure = LatestFailure(this.LastFailure, this.store.LastFailure, this.maintenance.LastFailure);
        return new DuckDbMetricExporterStatus(
            this.store.StagedRowCountSnapshot,
            this.store.StagedBytesSnapshot,
            this.store.IsFaulted,
            Volatile.Read(ref this.storeFinalized),
            Volatile.Read(ref this.finalFlushSucceeded),
            failure?.ToPublic());
    }

    private static FailureInfo? LatestFailure(FailureInfo? first, FailureInfo? second, FailureInfo? third)
    {
        var latest = first;
        if (second is not null && (latest is null || second.OccurredAtUtc > latest.OccurredAtUtc))
        {
            latest = second;
        }

        if (third is not null && (latest is null || third.OccurredAtUtc > latest.OccurredAtUtc))
        {
            latest = third;
        }

        return latest;
    }

    /// <summary>
    /// Runs one compaction, retention, and orphan-recovery maintenance pass immediately. The pass is
    /// serialized with the background maintenance timer and works when
    /// <see cref="DuckDbMetricExporterOptions.EnableBackgroundMaintenance"/> is disabled.
    /// </summary>
    /// <param name="cancellationToken">Optional cancellation token for the maintenance pass.</param>
    /// <returns>Counts for work completed during the pass and any unexpected failure.</returns>
    /// <exception cref="ObjectDisposedException">The exporter has been shut down or disposed.</exception>
    public DuckDbMetricMaintenanceResult RunMaintenanceOnce(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed), this);

        try
        {
            var report = this.maintenance.RunManualOnce(DateTimeOffset.UtcNow, cancellationToken);
            return new DuckDbMetricMaintenanceResult(
                report.CompactedGroups,
                report.RemovedPartitions,
                report.RestoredFragments,
                report.Canceled || cancellationToken.IsCancellationRequested,
                report.Failure?.ToPublic());
        }
        catch (ObjectDisposedException)
        {
            throw;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return new DuckDbMetricMaintenanceResult(0, 0, 0, Canceled: true, Error: null);
        }
        catch (Exception ex)
        {
            var failure = this.RecordFailure("RunMaintenanceOnce", "maintenance-failed", ex, emitEvent: true);
            return new DuckDbMetricMaintenanceResult(
                0,
                0,
                0,
                cancellationToken.IsCancellationRequested,
                failure.ToPublic());
        }
    }

    /// <inheritdoc/>
    public override ExportResult Export(in Batch<Metric> batch)
    {
        using var suppressionScope = SuppressInstrumentationScope.Begin();

        if (Volatile.Read(ref this.disposed))
        {
            return ExportResult.Failure;
        }

        var exportStart = MetricsDuckProfiler.Timestamp();
        try
        {
            try
            {
                var resource = this.ParentProvider.GetResource();
                var materializeStart = MetricsDuckProfiler.Timestamp();
                var materialized = MetricBatchMaterializer.Materialize(
                    batch,
                    resource,
                    this.options.IncludeExemplars,
                    this.options.PartitionByHour,
                    this.options.UsePrecomputedRowMetadata);
                MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.Materialize, materializeStart);

                var stageStart = MetricsDuckProfiler.Timestamp();
                var status = this.store.StageAndMaybeFlush(materialized, DateTimeOffset.UtcNow);
                MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.StageAndMaybeFlushCall, stageStart);
                if (status == StageStatus.Success)
                {
                    return ExportResult.Success;
                }

                this.RecordBackpressure(materialized);
                return ExportResult.Failure;
            }
            catch (Exception ex)
            {
                // The OpenTelemetry SDK must keep running when storage or I/O fails. Staged rows that were
                // already appended remain available for the next threshold, ForceFlush, or shutdown attempt.
                // When the store already recorded and emitted this exception, only record it on the exporter
                // so operators receive one event for the failure.
                var storeRecordedSameFailure = ReferenceEquals(this.store.LastFailure?.Exception, ex);
                this.RecordFailure("Export", "stage-or-flush-failed", ex, emitEvent: !storeRecordedSameFailure);
                return ExportResult.Failure;
            }
        }
        finally
        {
            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.ExportTotal, exportStart);
        }
    }

    /// <inheritdoc/>
    protected override bool OnForceFlush(int timeoutMilliseconds)
    {
        var deadline = Deadline.FromTimeoutMilliseconds(timeoutMilliseconds);
        try
        {
            if (!this.lifecycleGate.TryEnter(deadline.RemainingMilliseconds))
            {
                this.RecordFailure(
                    "ForceFlush",
                    "lifecycle-lock-timeout",
                    new TimeoutException("Timed out waiting for the exporter lifecycle lock."),
                    emitEvent: true);
                return false;
            }

            try
            {
                if (this.storeFinalized)
                {
                    return this.finalFlushSucceeded;
                }

                var flushed = this.store.TryFlush(deadline.RemainingMilliseconds);
                if (!flushed)
                {
                    var storeFailure = this.store.LastFailure;
                    if (storeFailure is not null)
                    {
                        this.RecordFailure("ForceFlush", "flush-returned-false", storeFailure.Exception, emitEvent: false);
                    }
                }

                return flushed;
            }
            finally
            {
                this.lifecycleGate.Exit();
            }
        }
        catch (Exception ex)
        {
            this.RecordFailure("ForceFlush", "force-flush-threw", ex, emitEvent: true);
            return false;
        }
    }

    /// <inheritdoc/>
    protected override bool OnShutdown(int timeoutMilliseconds)
    {
        return this.ShutdownCore(timeoutMilliseconds, "Shutdown");
    }

    /// <inheritdoc/>
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            if (!this.ShutdownCore(Timeout.Infinite, "Dispose"))
            {
                this.ApplyFailedDisposeTerminalPolicy();
            }
        }

        base.Dispose(disposing);
    }

    private bool ShutdownCore(int timeoutMilliseconds, string operation)
    {
        var deadline = Deadline.FromTimeoutMilliseconds(timeoutMilliseconds);
        try
        {
            if (!this.lifecycleGate.TryEnter(deadline.RemainingMilliseconds))
            {
                this.RecordFailure(
                    operation,
                    "lifecycle-lock-timeout",
                    new TimeoutException("Timed out waiting for the exporter lifecycle lock."),
                    emitEvent: true);
                return false;
            }

            try
            {
                if (!this.storeFinalized)
                {
                    // Stop accepting new exports and cancel background maintenance before the final
                    // flush. Staging is flushed and disposed atomically so an in-flight Export either
                    // lands before this flush or observes disposal and reports failure.
                    Volatile.Write(ref this.disposed, true);
                    this.maintenance.RequestStop();

                    var flushSucceeded = this.store.TryFlushAndDispose(
                        deadline.RemainingMilliseconds,
                        out var completed);
                    if (!completed)
                    {
                        var failure = this.store.LastFailure;
                        var error = failure?.Exception
                            ?? new InvalidOperationException("The final flush did not complete and no error was recorded.");
                        this.RecordFailure(operation, "final-flush-incomplete", error, emitEvent: true);
                        return false;
                    }

                    this.storeFinalized = true;
                    this.finalFlushSucceeded = flushSucceeded;
                    if (!flushSucceeded)
                    {
                        var failure = this.store.LastFailure;
                        var error = failure?.Exception
                            ?? new InvalidOperationException("The final flush completed with an error.");
                        this.RecordFailure(operation, "final-flush-completed-with-error", error, emitEvent: true);
                    }
                }

                var maintenanceStopped = this.maintenance.WaitForStop(deadline.RemainingMilliseconds);
                if (!maintenanceStopped)
                {
                    this.RecordFailure(
                        operation,
                        "maintenance-stop-timeout",
                        new TimeoutException("Timed out waiting for background maintenance to stop."),
                        emitEvent: true);
                }
                else
                {
                    // Keep the writer lock until background maintenance has fully stopped so a
                    // replacement writer cannot race an in-flight compaction or retention pass.
                    this.writerLock.Dispose();
                }

                return this.finalFlushSucceeded && maintenanceStopped;
            }
            finally
            {
                this.lifecycleGate.Exit();
            }
        }
        catch (Exception ex)
        {
            this.RecordFailure(operation, "shutdown-threw", ex, emitEvent: true);
            return false;
        }
    }

    private void ApplyFailedDisposeTerminalPolicy()
    {
        lock (this.lifecycleGate)
        {
            if (this.disposeTerminalPolicyApplied)
            {
                return;
            }

            // A concurrent Dispose/ShutdownCore may have finalized successfully between this thread's
            // failed attempt and this terminal-policy entry. Do not clobber its successful state,
            // close/dispose the store again, or emit a stale DisposeFailed.
            if (this.storeFinalized && this.finalFlushSucceeded)
            {
                return;
            }

            this.disposeTerminalPolicyApplied = true;

            var failure = this.LastFailure ?? this.store.LastFailure;
            this.store.CloseForTerminalDispose(out var stagedRows, out var stagedBytes, out var storeFaulted);

            // A concurrent ForceFlush may have published all remaining staged rows after this
            // thread's failed Dispose attempt but before acceptance was closed above. When no rows
            // remain and the store is not faulted, treat finalization as successful: release the
            // resources without reporting abandoned rows or overwriting the published state with
            // a failed finalization. This path is only taken when the store was not already finalized
            // (a completed-with-error finalization keeps its failed terminal state below).
            var recoveredByConcurrentFlush = !this.storeFinalized
                && stagedRows == 0
                && stagedBytes == 0
                && !storeFaulted;

            Exception exception;
            if (recoveredByConcurrentFlush)
            {
                this.storeFinalized = true;
                this.finalFlushSucceeded = true;
                exception = failure?.Exception
                    ?? new InvalidOperationException("Dispose recovered after a concurrent flush, but store release failed.");
            }
            else
            {
                exception = failure?.Exception
                    ?? new InvalidOperationException("Dispose could not complete the final flush and no error was recorded.");
                if (failure is null)
                {
                    this.RecordFailure("Dispose", "final-flush-failed", exception, emitEvent: false);
                }

                this.storeFinalized = true;
                this.finalFlushSucceeded = false;
            }

            Exception? releaseError = null;
            try
            {
                this.maintenance.RequestStop();
                _ = this.maintenance.WaitForStop(Timeout.Infinite);
            }
            catch (Exception ex)
            {
                releaseError = ex;
                Volatile.Write(ref this.lastSecondaryFailure, FailureInfo.Create("Dispose", "maintenance-stop-failed", ex));
            }

            try
            {
                this.store.Dispose();
            }
            catch (Exception ex)
            {
                releaseError ??= ex;
                Volatile.Write(ref this.lastSecondaryFailure, FailureInfo.Create("Dispose", "store-release-failed", ex));
            }

            try
            {
                this.writerLock.Dispose();
            }
            catch (Exception ex)
            {
                releaseError ??= ex;
                Volatile.Write(ref this.lastSecondaryFailure, FailureInfo.Create("Dispose", "writer-lock-release-failed", ex));
            }

            if (!recoveredByConcurrentFlush || releaseError is not null)
            {
                var storeReleased = this.store.IsDisposed;
                MetricsDuckEventSource.Log.DisposeFailed(
                    FailureInfo.TypeName(exception),
                    exception.Message,
                    stagedRows,
                    stagedBytes,
                    storeFaulted,
                    storeReleased,
                    releaseError is null ? string.Empty : FailureInfo.TypeName(releaseError),
                    releaseError?.Message ?? string.Empty);
                this.logger.LogError(
                    exception,
                    "MetricsDuck Dispose failed to finalize and abandoned staged rows: exceptionType={ExceptionType} message={ExceptionMessage} stagedRows={StagedRows} stagedBytes={StagedBytes} storeFaulted={StoreFaulted} storeReleased={StoreReleased} releaseExceptionType={ReleaseExceptionType} releaseMessage={ReleaseMessage}",
                    FailureInfo.TypeName(exception),
                    exception.Message,
                    stagedRows,
                    stagedBytes,
                    storeFaulted,
                    storeReleased,
                    releaseError is null ? string.Empty : FailureInfo.TypeName(releaseError),
                    releaseError?.Message ?? string.Empty);
            }
        }
    }

    private void RecordBackpressure(MetricBatch batch)
    {
        var stagedRows = this.store.StagedRowCountSnapshot;
        var stagedBytes = this.store.StagedBytesSnapshot;
        var reason = this.BuildBackpressureReason(batch, stagedRows, stagedBytes);
        this.RecordFailure("Export", "backpressure", new InvalidOperationException(reason), emitEvent: false);
        MetricsDuckEventSource.Log.ExportBackpressure(
            "Export",
            "backpressure",
            reason,
            batch.TotalRows,
            batch.EstimatedBytes,
            stagedRows,
            stagedBytes);
        this.logger.LogWarning(
            "MetricsDuck export rejected batch due to staging backpressure: operation={Operation} context={Context} reason={Reason} batchRows={BatchRows} batchBytes={BatchBytes} stagedRows={StagedRows} stagedBytes={StagedBytes}",
            "Export",
            "backpressure",
            reason,
            batch.TotalRows,
            batch.EstimatedBytes,
            stagedRows,
            stagedBytes);
    }

    private string BuildBackpressureReason(MetricBatch batch, long stagedRows, long stagedBytes)
    {
        var rowsExceeded = stagedRows + batch.TotalRows > this.options.MaxStagedRows;
        var bytesExceeded = stagedBytes + batch.EstimatedBytes > this.options.MaxStagedBytes;
        if (rowsExceeded && bytesExceeded)
        {
            return string.Create(
                CultureInfo.InvariantCulture,
                $"batch rows ({batch.TotalRows}) plus staged rows ({stagedRows}) exceed MaxStagedRows ({this.options.MaxStagedRows}); batch bytes ({batch.EstimatedBytes}) plus staged bytes ({stagedBytes}) exceed MaxStagedBytes ({this.options.MaxStagedBytes})");
        }

        if (rowsExceeded)
        {
            return string.Create(
                CultureInfo.InvariantCulture,
                $"batch rows ({batch.TotalRows}) plus staged rows ({stagedRows}) exceed MaxStagedRows ({this.options.MaxStagedRows})");
        }

        if (bytesExceeded)
        {
            return string.Create(
                CultureInfo.InvariantCulture,
                $"batch bytes ({batch.EstimatedBytes}) plus staged bytes ({stagedBytes}) exceed MaxStagedBytes ({this.options.MaxStagedBytes})");
        }

        return "staging has insufficient capacity for the incoming batch";
    }

    private FailureInfo RecordFailure(string operation, string context, Exception exception, bool emitEvent)
    {
        var failure = FailureInfo.Create(operation, context, exception);
        Volatile.Write(ref this.lastFailure, failure);
        if (emitEvent)
        {
            // Reads must not take store.gate: lifecycle-lock timeouts reach here while another thread
            // may be holding the store gate in a long-running COPY. The staged counters are written
            // independently for diagnostics only.
            var stagedRows = this.store.StagedRowCountSnapshot;
            var stagedBytes = this.store.StagedBytesSnapshot;
            var finalized = Volatile.Read(ref this.storeFinalized);
            MetricsDuckEventSource.Log.OperationFailed(
                operation,
                context,
                FailureInfo.TypeName(exception),
                exception.Message,
                stagedRows,
                stagedBytes,
                finalized);
            this.logger.LogError(
                exception,
                "MetricsDuck exporter operation failed: operation={Operation} context={Context} exceptionType={ExceptionType} message={ExceptionMessage} stagedRows={StagedRows} stagedBytes={StagedBytes} storeFinalized={StoreFinalized}",
                operation,
                context,
                FailureInfo.TypeName(exception),
                exception.Message,
                stagedRows,
                stagedBytes,
                finalized);
        }

        return failure;
    }
}
