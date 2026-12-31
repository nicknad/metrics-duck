using System.Runtime.ExceptionServices;
using Apache.Arrow;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MetricsDuck.Internal;

internal enum StageStatus
{
    Success,
    Backpressure,
    FlushRequested,
    StagedFlushRequested,
}

/// <summary>
/// Owns the private in-memory DuckDB staging database, its appenders, and the Parquet flush that
/// publishes immutable fragments. All members are thread-safe. The staging database file is never
/// opened by any other process, which is what keeps readers free of DuckDB file-lock contention.
/// </summary>
internal sealed class DuckDbMetricStore : IMetricStagingStore
{
    private const string MetricPointsTable = "stage_metric_points";
    private const string HistogramsTable = "stage_histograms";
    private const string ExemplarsTable = "stage_exemplars";

    private readonly Lock gate = new();
    private readonly object fileGate;
    private readonly DuckDbMetricExporterOptions options;
    private readonly bool useArrowMapStaging;
    private readonly bool deferFlush;
    private readonly string dataDirectory;
    private readonly DuckDBConnection connection;
    private readonly ILogger logger;
    private readonly DataDirectoryWriterLock? ownedWriterLock;
    private readonly Dictionary<PartitionKey, StagedPartitionTally> stagedPartitions = [];
    private Appenders? appenders;
    private bool disposed;
    private bool acceptanceClosed;
    private FailureInfo? lastFailure;
    private Exception? faultError;
    private Exception? cleanupError;

    private long stagedRows;
    private long stagedBytes;
    private DateTimeOffset? firstStagedAt;
    private long firstStagedAtTicks;

    public DuckDbMetricStore(
        DuckDbMetricExporterOptions options,
        ILogger? logger = null,
        DataDirectoryWriterLock? writerLock = null,
        object? sharedFileGate = null,
        bool deferFlush = false)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();

        this.options = options;
        this.useArrowMapStaging = options.UseArrowMapStaging;
        this.fileGate = sharedFileGate ?? new object();
        this.deferFlush = deferFlush;
        this.logger = logger ?? NullLogger.Instance;
        this.dataDirectory = Path.GetFullPath(options.DataDirectory);
        Directory.CreateDirectory(this.dataDirectory);
        this.ownedWriterLock = writerLock is null ? DataDirectoryWriterLock.Acquire(this.dataDirectory) : null;
        try
        {
            DatasetSchema.EnsureVersion(this.dataDirectory);

            this.connection = new DuckDBConnection("Data Source=:memory:");
            try
            {
                this.connection.Open();
                if (options.CopyExperiment is { } copyExperiment)
                {
                    foreach (var statement in copyExperiment.BuildConnectionSetupStatements())
                    {
                        DuckDbSql.Execute(this.connection, statement);
                    }
                }

                DuckDbSql.Execute(
                    this.connection,
                    this.useArrowMapStaging
                        ? BuildArrowMapSchemaSql(includeExemplars: options.IncludeExemplars)
                        : BuildSchemaSql(includeExemplars: options.IncludeExemplars));
            }
            catch
            {
                this.connection.Dispose();
                throw;
            }
        }
        catch
        {
            this.ownedWriterLock?.Dispose();
            throw;
        }
    }

    public object FileGate => this.fileGate;

    public int StagedRowCount
    {
        get
        {
            lock (this.gate)
            {
                return checked((int)this.stagedRows);
            }
        }
    }

    public long StagedBytes
    {
        get
        {
            lock (this.gate)
            {
                return this.stagedBytes;
            }
        }
    }

    // Non-blocking snapshots for diagnostics emitted while another thread may hold the staging gate
    // (for example, during a long-running COPY).
    public int StagedRowCountSnapshot => checked((int)Volatile.Read(ref this.stagedRows));

    public long StagedBytesSnapshot => Volatile.Read(ref this.stagedBytes);

    // Lock-free mirror of firstStagedAt (UTC ticks, 0 when staging is empty) for diagnostics
    // emitted while another thread may hold the staging gate. Updated under the gate at every
    // firstStagedAt assignment via SetFirstStagedAtLocked.
    public long FirstStagedAtTicksSnapshot => Volatile.Read(ref this.firstStagedAtTicks);

    public FailureInfo? LastFailure => Volatile.Read(ref this.lastFailure);

    internal Exception? LastError => this.LastFailure?.Exception;

    internal Exception? CleanupError => Volatile.Read(ref this.cleanupError);

    internal Exception? FaultError => Volatile.Read(ref this.faultError);

    public bool IsFaulted => Volatile.Read(ref this.faultError) is not null;

    public bool IsDisposed
    {
        get
        {
            lock (this.gate)
            {
                return this.disposed;
            }
        }
    }

    public StageStatus StageAndMaybeFlush(MetricBatch batch, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(batch);

        var waitStart = MetricsDuckProfiler.Timestamp();
        lock (this.gate)
        {
            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.StoreGateWait, waitStart);
            var heldStart = MetricsDuckProfiler.Timestamp();
            try
            {
                return this.StageAndMaybeFlushLocked(batch, now);
            }
            finally
            {
                MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.StoreGateHeld, heldStart);
            }
        }
    }

    private StageStatus StageAndMaybeFlushLocked(MetricBatch batch, DateTimeOffset now)
    {
        ObjectDisposedException.ThrowIf(this.disposed || this.acceptanceClosed, this);
        this.ThrowIfFaultedLocked();

        if (batch.IsEmpty)
        {
            // Periodic readers still call Export for empty collections. Honor the age trigger
            // for rows that were staged by an earlier export even when no new rows arrive.
            if (this.IsFlushDue(now))
            {
                if (this.deferFlush)
                {
                    return StageStatus.FlushRequested;
                }

                this.FlushFromStageLocked("empty-batch-age-flush");
            }

            return StageStatus.Success;
        }

        if (!this.HasCapacity(batch))
        {
            if (this.stagedRows > 0)
            {
                if (this.deferFlush)
                {
                    return StageStatus.FlushRequested;
                }

                // Make room before applying backpressure. If this flush fails, the exception propagates
                // and the incoming batch is not appended.
                this.FlushFromStageLocked("capacity-pressure-flush");
            }

            if (!this.HasCapacity(batch))
            {
                return StageStatus.Backpressure;
            }
        }

        try
        {
            var appendStart = MetricsDuckProfiler.Timestamp();
            try
            {
                if (this.useArrowMapStaging)
                {
                    this.AppendArrowBatchLocked(batch, now);
                }
                else
                {
                    this.AppendBatchLocked(batch, now);
                }
            }
            finally
            {
                MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendTotal, appendStart);
            }
        }
        catch (Exception ex)
        {
            // AppendBatchLocked rolls back its batch transaction and leaves no staged rows or
            // counters behind. Drop any partially created appender so the next export or flush
            // starts clean. A rollback failure already recorded the primary fault and emitted
            // CleanupFailed, so keep that diagnostic intact instead of overwriting it.
            this.DiscardAppendersLocked();
            if (!this.IsFaulted)
            {
                this.RecordFailureLocked("StageAndMaybeFlush", "batch-append-failed", ex, isTimeout: false);
            }

            throw;
        }

        if (this.IsFlushDue(now))
        {
            if (this.deferFlush)
            {
                return StageStatus.StagedFlushRequested;
            }

            this.FlushFromStageLocked("threshold-flush");
        }

        return StageStatus.Success;
    }

    public void Flush()
    {
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            this.ThrowIfFaultedLocked();
            try
            {
                this.FlushLocked(Deadline.Infinite, CancellationToken.None);
            }
            catch (Exception ex)
            {
                this.RecordFailureLocked("Flush", "flush-failed", ex, isTimeout: false);
                throw;
            }
        }
    }

    /// <summary>
    /// Attempts to flush pending rows within a single timeout scope covering the staging-lock wait,
    /// file-publication gate wait, and DuckDB staging-to-Parquet COPY. If the deadline expires before
    /// publication, the COPY is interrupted, temporary files are removed, staged rows remain, and
    /// <see langword="false"/> is returned.
    /// </summary>
    public bool TryFlush(int timeoutMilliseconds)
    {
        var deadline = Deadline.FromTimeoutMilliseconds(timeoutMilliseconds);
        if (!this.gate.TryEnter(deadline.RemainingMilliseconds))
        {
            this.RecordFailureOutsideLock(
                "TryFlush",
                "staging-lock-timeout",
                new TimeoutException("Timed out waiting for the staging lock."),
                isTimeout: true);
            return false;
        }

        try
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            this.ThrowIfFaultedLocked();
            using var cancellation = deadline.CreateCancellationSource();
            try
            {
                this.FlushLocked(deadline, cancellation.Token);
                return true;
            }
            catch (OperationCanceledException ex)
            {
                this.RecordFailureLocked("TryFlush", "flush-canceled-or-timed-out", ex, isTimeout: true);
                return false;
            }
            catch (Exception ex)
            {
                this.RecordFailureLocked("TryFlush", "flush-failed", ex, isTimeout: false);
                throw;
            }
        }
        finally
        {
            this.gate.Exit();
        }
    }

    /// <summary>
    /// Atomically flushes staged rows, marks the store disposed, and releases its connection under
    /// one lock acquisition. An export either completes before this final flush or observes disposal;
    /// no batch can be appended between the final flush and disposal.
    /// </summary>
    /// <param name="timeoutMilliseconds">
    /// Maximum duration of the final flush scope, covering the staging-lock wait, file-publication
    /// gate wait, DuckDB COPY, and disposal.
    /// </param>
    /// <param name="completed">
    /// <see langword="true"/> when the final flush succeeded and the store was disposed (the return value
    /// reports any connection-disposal failure); <see langword="false"/> when the final flush could not
    /// complete because the deadline expired or a DuckDB/I/O error occurred, leaving the store open with
    /// its staged rows intact so a later call can retry. A faulted store instead throws the recorded
    /// fault error without flushing or disposing.
    /// </param>
    public bool TryFlushAndDispose(int timeoutMilliseconds, out bool completed)
    {
        completed = false;
        var deadline = Deadline.FromTimeoutMilliseconds(timeoutMilliseconds);
        if (!this.gate.TryEnter(deadline.RemainingMilliseconds))
        {
            this.RecordFailureOutsideLock(
                "TryFlushAndDispose",
                "staging-lock-timeout",
                new TimeoutException("Timed out waiting for the staging lock."),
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

            this.ThrowIfFaultedLocked();

            using var cancellation = deadline.CreateCancellationSource();
            try
            {
                this.FlushLocked(deadline, cancellation.Token);
            }
            catch (OperationCanceledException ex)
            {
                // Deadline expiry leaves the store open with its staged rows intact so a later
                // ForceFlush/Dispose can retry. Staging is only discarded after a
                // completed final flush.
                this.RecordFailureLocked("TryFlushAndDispose", "final-flush-canceled-or-timed-out", ex, isTimeout: true);
                return false;
            }
            catch (Exception ex)
            {
                // Non-cancellation failures (DuckDB/I/O or salvage fault) also leave the store open
                // with its staged rows intact so a later ForceFlush/Dispose can retry or apply the
                // terminal disposal policy.
                this.RecordFailureLocked("TryFlushAndDispose", "final-flush-failed", ex, isTimeout: false);
                return false;
            }

            var success = true;
            this.disposed = true;
            this.DiscardAppendersLocked();
            try
            {
                this.connection.Dispose();
            }
            catch (Exception ex)
            {
                success = false;
                this.RecordFailureLocked("TryFlushAndDispose", "connection-dispose-failed", ex, isTimeout: false);
            }
            finally
            {
                this.ownedWriterLock?.Dispose();
            }

            completed = true;
            return success;
        }
        finally
        {
            this.gate.Exit();
        }
    }

    /// <summary>
    /// Closes staging acceptance and captures the counts abandoned by the failed-dispose terminal
    /// policy under one lock acquisition, so no export can stage between the snapshot and disposal.
    /// </summary>
    public void CloseForTerminalDispose(out long stagedRows, out long stagedBytes, out bool storeFaulted)
    {
        lock (this.gate)
        {
            this.acceptanceClosed = true;
            stagedRows = this.stagedRows;
            stagedBytes = this.stagedBytes;
            storeFaulted = this.IsFaulted;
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
            this.DiscardAppendersLocked();
            try
            {
                this.connection.Dispose();
            }
            finally
            {
                this.ownedWriterLock?.Dispose();
            }
        }
    }

    private static string BuildSchemaSql(bool includeExemplars)
    {
        var sql = $"""
            SET TimeZone = 'UTC';

            CREATE TABLE {MetricPointsTable} (
                ts_utc TIMESTAMPTZ NOT NULL,
                metric_name VARCHAR NOT NULL,
                metric_unit VARCHAR,
                instrument_kind VARCHAR NOT NULL,
                temporality VARCHAR,
                value_double DOUBLE NOT NULL,
                attribute_keys VARCHAR[] NOT NULL,
                attribute_values VARCHAR[] NOT NULL,
                resource_keys VARCHAR[] NOT NULL,
                resource_values VARCHAR[] NOT NULL,
                is_overflow BOOLEAN NOT NULL
            );

            CREATE TABLE {HistogramsTable} (
                ts_utc TIMESTAMPTZ NOT NULL,
                metric_name VARCHAR NOT NULL,
                metric_unit VARCHAR,
                temporality VARCHAR,
                count UBIGINT NOT NULL,
                sum_double DOUBLE NOT NULL,
                min_double DOUBLE,
                max_double DOUBLE,
                explicit_bounds DOUBLE[],
                bucket_counts UBIGINT[],
                exp_scale INTEGER,
                exp_zero_count UBIGINT,
                pos_offset INTEGER,
                pos_counts UBIGINT[],
                neg_offset INTEGER,
                neg_counts UBIGINT[],
                attribute_keys VARCHAR[] NOT NULL,
                attribute_values VARCHAR[] NOT NULL,
                resource_keys VARCHAR[] NOT NULL,
                resource_values VARCHAR[] NOT NULL,
                is_overflow BOOLEAN NOT NULL
            );
            """;

        if (includeExemplars)
        {
            sql += $"""

                CREATE TABLE {ExemplarsTable} (
                    ts_utc TIMESTAMPTZ NOT NULL,
                    metric_name VARCHAR NOT NULL,
                    value_double DOUBLE NOT NULL,
                    trace_id VARCHAR,
                    span_id VARCHAR,
                    filtered_keys VARCHAR[] NOT NULL,
                    filtered_values VARCHAR[] NOT NULL
                );
                """;
        }

        return sql;
    }

    private static string BuildArrowMapSchemaSql(bool includeExemplars)
    {
        var sql = $"""
            SET TimeZone = 'UTC';

            CREATE TABLE {MetricPointsTable} (
                ts_utc TIMESTAMPTZ NOT NULL,
                metric_name VARCHAR NOT NULL,
                metric_unit VARCHAR,
                instrument_kind VARCHAR NOT NULL,
                temporality VARCHAR,
                value_double DOUBLE NOT NULL,
                attributes MAP(VARCHAR, VARCHAR),
                resource_attrs MAP(VARCHAR, VARCHAR),
                is_overflow BOOLEAN NOT NULL
            );

            CREATE TABLE {HistogramsTable} (
                ts_utc TIMESTAMPTZ NOT NULL,
                metric_name VARCHAR NOT NULL,
                metric_unit VARCHAR,
                temporality VARCHAR,
                count UBIGINT NOT NULL,
                sum_double DOUBLE NOT NULL,
                min_double DOUBLE,
                max_double DOUBLE,
                explicit_bounds DOUBLE[],
                bucket_counts UBIGINT[],
                exp_scale INTEGER,
                exp_zero_count UBIGINT,
                pos_offset INTEGER,
                pos_counts UBIGINT[],
                neg_offset INTEGER,
                neg_counts UBIGINT[],
                attributes MAP(VARCHAR, VARCHAR),
                resource_attrs MAP(VARCHAR, VARCHAR),
                is_overflow BOOLEAN NOT NULL
            );
            """;

        if (includeExemplars)
        {
            sql += $"""

                CREATE TABLE {ExemplarsTable} (
                    ts_utc TIMESTAMPTZ NOT NULL,
                    metric_name VARCHAR NOT NULL,
                    value_double DOUBLE NOT NULL,
                    trace_id VARCHAR,
                    span_id VARCHAR,
                    filtered_attributes MAP(VARCHAR, VARCHAR)
                );
                """;
        }

        return sql;
    }

    private bool HasCapacity(MetricBatch batch)
    {
        return this.stagedRows + batch.TotalRows <= this.options.MaxStagedRows
            && this.stagedBytes + batch.EstimatedBytes <= this.options.MaxStagedBytes;
    }

    private bool IsFlushDue(DateTimeOffset now)
    {
        if (this.stagedRows == 0)
        {
            return false;
        }

        if (this.stagedRows >= this.options.FlushRowThreshold)
        {
            return true;
        }

        if (this.options.FlushByteThreshold > 0 && this.stagedBytes >= this.options.FlushByteThreshold)
        {
            return true;
        }

        return this.firstStagedAt is { } first && now - first >= this.options.FlushAge;
    }

    private Appenders EnsureAppendersLocked(MetricBatch batch)
    {
        if (this.appenders is not null)
        {
            return this.appenders;
        }

#pragma warning disable IDISP001 // Appenders are stored in this.appenders and disposed by CloseAppendersLocked, DiscardAppendersLocked, or the catch below.
        DuckDBAppender? points = null;
        DuckDBAppender? histograms = null;
        DuckDBAppender? exemplars = null;
        var lazy = this.options.UseLazyAppenders;

        try
        {
            if (!lazy || batch.Points.Count > 0)
            {
                points = this.connection.CreateAppender(MetricPointsTable);
            }

            if (!lazy || batch.Histograms.Count > 0)
            {
                histograms = this.connection.CreateAppender(HistogramsTable);
            }

            if (this.options.IncludeExemplars && (!lazy || batch.Exemplars.Count > 0))
            {
                exemplars = this.connection.CreateAppender(ExemplarsTable);
            }

            this.appenders = new Appenders(points, histograms, exemplars);
            return this.appenders;
        }
        catch
        {
            DisposeIgnoringErrors(points);
            DisposeIgnoringErrors(histograms);
            DisposeIgnoringErrors(exemplars);
            throw;
        }
#pragma warning restore IDISP001
    }

    private void AppendBatchLocked(MetricBatch batch, DateTimeOffset now)
    {
        // Accumulate only per-partition deltas while appending. All rows in this batch share the
        // same staging time `now`, so the post-commit merge needs O(partitions) state rather than
        // an O(rows) pending list.
        Dictionary<PartitionKey, StagedPartitionDelta> deltas = [];
        DuckDbSql.Execute(this.connection, "BEGIN TRANSACTION;");

        try
        {
            var openStart = MetricsDuckProfiler.Timestamp();
            var writers = this.EnsureAppendersLocked(batch);
            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendOpenAppenders, openStart);
            var rowsStart = MetricsDuckProfiler.Timestamp();

            foreach (var record in batch.Points)
            {
                writers.Points?.AppendRow(record, static (row, r) =>
                {
                    row.AppendValue(r.Timestamp);
                    row.AppendValue(r.MetricName);
                    if (r.MetricUnit is null)
                    {
                        row.AppendNullValue();
                    }
                    else
                    {
                        row.AppendValue(r.MetricUnit);
                    }

                    row.AppendValue(r.InstrumentKind);
                    if (r.Temporality is null)
                    {
                        row.AppendNullValue();
                    }
                    else
                    {
                        row.AppendValue(r.Temporality);
                    }

                    row.AppendValue(r.Value);
                    row.AppendValue(r.AttributeKeys);
                    row.AppendValue(r.AttributeValues);
                    row.AppendValue(r.ResourceKeys);
                    row.AppendValue(r.ResourceValues);
                    row.AppendValue(r.IsOverflow);
                });

                this.AccumulateStagedDelta(deltas, MetricTable.MetricPoints, record.Timestamp, record.EstimatedBytes > 0 ? record.EstimatedBytes : ByteEstimate.For(record), this.options.UsePrecomputedRowMetadata ? record.Partition : null);
            }

            foreach (var record in batch.Histograms)
            {
                writers.Histograms?.AppendRow(record, static (row, r) =>
                {
                    row.AppendValue(r.Timestamp);
                    row.AppendValue(r.MetricName);
                    if (r.MetricUnit is null)
                    {
                        row.AppendNullValue();
                    }
                    else
                    {
                        row.AppendValue(r.MetricUnit);
                    }

                    if (r.Temporality is null)
                    {
                        row.AppendNullValue();
                    }
                    else
                    {
                        row.AppendValue(r.Temporality);
                    }

                    row.AppendValue(r.Count);
                    row.AppendValue(r.Sum);
                    if (r.Min is null)
                    {
                        row.AppendNullValue();
                    }
                    else
                    {
                        row.AppendValue(r.Min.Value);
                    }

                    if (r.Max is null)
                    {
                        row.AppendNullValue();
                    }
                    else
                    {
                        row.AppendValue(r.Max.Value);
                    }

                    AppendNullableList(row, r.ExplicitBounds);
                    AppendNullableList(row, r.BucketCounts);
                    row.AppendValue(r.ExpScale);
                    row.AppendValue(r.ExpZeroCount);
                    row.AppendValue(r.PosOffset);
                    AppendNullableList(row, r.PosCounts);
                    row.AppendValue(r.NegOffset);
                    AppendNullableList(row, r.NegCounts);
                    row.AppendValue(r.AttributeKeys);
                    row.AppendValue(r.AttributeValues);
                    row.AppendValue(r.ResourceKeys);
                    row.AppendValue(r.ResourceValues);
                    row.AppendValue(r.IsOverflow);
                });

                this.AccumulateStagedDelta(deltas, MetricTable.Histograms, record.Timestamp, record.EstimatedBytes > 0 ? record.EstimatedBytes : ByteEstimate.For(record), this.options.UsePrecomputedRowMetadata ? record.Partition : null);
            }

            if (writers.Exemplars is not null)
            {
                foreach (var record in batch.Exemplars)
                {
                    writers.Exemplars.AppendRow(record, static (row, r) =>
                    {
                        row.AppendValue(r.Timestamp);
                        row.AppendValue(r.MetricName);
                        row.AppendValue(r.Value);
                        if (r.TraceId is null)
                        {
                            row.AppendNullValue();
                        }
                        else
                        {
                            row.AppendValue(r.TraceId);
                        }

                        if (r.SpanId is null)
                        {
                            row.AppendNullValue();
                        }
                        else
                        {
                            row.AppendValue(r.SpanId);
                        }

                        row.AppendValue(r.FilteredKeys);
                        row.AppendValue(r.FilteredValues);
                    });

                    this.AccumulateStagedDelta(deltas, MetricTable.Exemplars, record.Timestamp, record.EstimatedBytes > 0 ? record.EstimatedBytes : ByteEstimate.For(record), this.options.UsePrecomputedRowMetadata ? record.Partition : null);
                }
            }

            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendRows, rowsStart);

            // Closing the appenders flushes their buffered chunks into this transaction. If any
            // append/close/commit fails, roll back the whole batch so staging tables and counters
            // stay exactly as they were before the batch.
            var closeStart = MetricsDuckProfiler.Timestamp();
            this.CloseAppendersLocked();
            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendCloseAppenders, closeStart);
            var commitStart = MetricsDuckProfiler.Timestamp();
            DuckDbSql.Execute(this.connection, "COMMIT;");
            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendCommit, commitStart);
        }
        catch (Exception primary)
        {
            this.DiscardAppendersLocked();
            try
            {
                DuckDbSql.Execute(this.connection, "ROLLBACK;");
            }
            catch (Exception rollbackError)
            {
                // Preserve the original append/close/commit failure as the primary fault; record the
                // rollback failure and fault the store because transaction state is no longer trusted.
                this.MarkFaultedLocked(
                    "AppendBatchLocked",
                    "rollback-failed",
                    primary,
                    rollbackError,
                    retainedPartitions: 0);
            }

            throw;
        }

        this.MergeStagedDeltas(deltas, now);
    }

    private void AppendArrowBatchLocked(MetricBatch batch, DateTimeOffset now)
    {
        Dictionary<PartitionKey, StagedPartitionDelta> deltas = [];
        DuckDbSql.Execute(this.connection, "BEGIN TRANSACTION;");
        try
        {
            DuckDBArrowAppender? pointsAppender = null;
            DuckDBArrowAppender? histogramsAppender = null;
            DuckDBArrowAppender? exemplarsAppender = null;
            try
            {
                var openStart = MetricsDuckProfiler.Timestamp();
                pointsAppender = batch.Points.Count > 0 ? this.connection.CreateArrowAppender(MetricPointsTable) : null;
                histogramsAppender = batch.Histograms.Count > 0 ? this.connection.CreateArrowAppender(HistogramsTable) : null;
                exemplarsAppender = batch.Exemplars.Count > 0 && this.options.IncludeExemplars
                    ? this.connection.CreateArrowAppender(ExemplarsTable)
                    : null;
                MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendOpenAppenders, openStart);

                var rowsStart = MetricsDuckProfiler.Timestamp();
                if (pointsAppender is not null)
                {
                    var buildStart = MetricsDuckProfiler.Timestamp();
                    using var pointsBatch = ArrowMetricBatchBuilder.BuildPoints(batch.Points);
                    MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendArrowBuildPoints, buildStart);
                    var nativeStart = MetricsDuckProfiler.Timestamp();
                    pointsAppender.AppendBatch(pointsBatch);
                    MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendArrowNativePoints, nativeStart);
                    foreach (var record in batch.Points)
                    {
                        this.AccumulateStagedDelta(deltas, MetricTable.MetricPoints, record.Timestamp, record.EstimatedBytes > 0 ? record.EstimatedBytes : ByteEstimate.For(record), this.options.UsePrecomputedRowMetadata ? record.Partition : null);
                    }
                }

                if (histogramsAppender is not null)
                {
                    var buildStart = MetricsDuckProfiler.Timestamp();
                    using var histogramsBatch = ArrowMetricBatchBuilder.BuildHistograms(batch.Histograms);
                    MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendArrowBuildHistograms, buildStart);
                    var nativeStart = MetricsDuckProfiler.Timestamp();
                    histogramsAppender.AppendBatch(histogramsBatch);
                    MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendArrowNativeHistograms, nativeStart);
                    foreach (var record in batch.Histograms)
                    {
                        this.AccumulateStagedDelta(deltas, MetricTable.Histograms, record.Timestamp, record.EstimatedBytes > 0 ? record.EstimatedBytes : ByteEstimate.For(record), this.options.UsePrecomputedRowMetadata ? record.Partition : null);
                    }
                }

                if (exemplarsAppender is not null)
                {
                    var buildStart = MetricsDuckProfiler.Timestamp();
                    using var exemplarsBatch = ArrowMetricBatchBuilder.BuildExemplars(batch.Exemplars);
                    MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendArrowBuildExemplars, buildStart);
                    var nativeStart = MetricsDuckProfiler.Timestamp();
                    exemplarsAppender.AppendBatch(exemplarsBatch);
                    MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendArrowNativeExemplars, nativeStart);
                    foreach (var record in batch.Exemplars)
                    {
                        this.AccumulateStagedDelta(deltas, MetricTable.Exemplars, record.Timestamp, record.EstimatedBytes > 0 ? record.EstimatedBytes : ByteEstimate.For(record), this.options.UsePrecomputedRowMetadata ? record.Partition : null);
                    }
                }

                MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendRows, rowsStart);

                var closeStart = MetricsDuckProfiler.Timestamp();
                pointsAppender?.Close();
                histogramsAppender?.Close();
                exemplarsAppender?.Close();
                MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendCloseAppenders, closeStart);
            }
            catch
            {
                // Preserve the primary append/close failure: dispose every appender
                // best-effort so a throwing Dispose neither masks it nor leaks the rest.
                Exception? ignored = null;
                DisposeArrowAppenders(pointsAppender, histogramsAppender, exemplarsAppender, ref ignored);
                throw;
            }

            Exception? disposeError = null;
            DisposeArrowAppenders(pointsAppender, histogramsAppender, exemplarsAppender, ref disposeError);
            if (disposeError is not null)
            {
                ExceptionDispatchInfo.Capture(disposeError).Throw();
            }

            var commitStart = MetricsDuckProfiler.Timestamp();
            DuckDbSql.Execute(this.connection, "COMMIT;");
            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.AppendCommit, commitStart);
        }
        catch (Exception primary)
        {
            try
            {
                DuckDbSql.Execute(this.connection, "ROLLBACK;");
            }
            catch (Exception rollbackError)
            {
                this.MarkFaultedLocked(
                    "AppendArrowBatchLocked",
                    "rollback-failed",
                    primary,
                    rollbackError,
                    retainedPartitions: 0);
            }

            throw;
        }

        this.MergeStagedDeltas(deltas, now);
    }

    private static void AppendNullableList<T>(IDuckDBAppenderRow row, T[]? values)
    {
        if (values is null)
        {
            row.AppendNullValue();
        }
        else
        {
            row.AppendValue((IEnumerable<T>)values);
        }
    }

    private void AccumulateStagedDelta(
        Dictionary<PartitionKey, StagedPartitionDelta> deltas,
        MetricTable table,
        DateTimeOffset timestamp,
        long estimatedBytes,
        PartitionKey? precomputedPartition = null)
    {
        var partition = precomputedPartition ?? PartitionKey.From(table, timestamp, this.options.PartitionByHour);
        if (deltas.TryGetValue(partition, out var delta))
        {
            deltas[partition] = new StagedPartitionDelta(delta.Rows + 1, delta.Bytes + estimatedBytes);
        }
        else
        {
            deltas.Add(partition, new StagedPartitionDelta(1, estimatedBytes));
        }
    }

    private void MergeStagedDeltas(Dictionary<PartitionKey, StagedPartitionDelta> deltas, DateTimeOffset now)
    {
        if (deltas.Count == 0)
        {
            return;
        }

        foreach (var (partition, delta) in deltas)
        {
            if (this.stagedPartitions.TryGetValue(partition, out var tally))
            {
                this.stagedPartitions[partition] = new StagedPartitionTally(
                    tally.Rows + delta.Rows,
                    tally.Bytes + delta.Bytes,
                    tally.FirstStagedAt);
            }
            else
            {
                this.stagedPartitions.Add(partition, new StagedPartitionTally(delta.Rows, delta.Bytes, now));
            }

            this.stagedRows += delta.Rows;
            this.stagedBytes += delta.Bytes;
        }

        if (this.firstStagedAt is null)
        {
            this.SetFirstStagedAtLocked(now);
        }
    }

    private void SetFirstStagedAtLocked(DateTimeOffset? value)
    {
        this.firstStagedAt = value;
        Volatile.Write(ref this.firstStagedAtTicks, value?.UtcTicks ?? 0);
    }

    private void FlushLocked(Deadline deadline, CancellationToken cancellationToken)
    {
        this.CloseAppendersLocked();

        if (this.stagedRows == 0 && this.stagedPartitions.Count == 0)
        {
            this.SetFirstStagedAtLocked(null);
            return;
        }

        var flushStart = MetricsDuckProfiler.Timestamp();
        try
        {
            this.FlushCoreLocked(deadline, cancellationToken);
        }
        finally
        {
            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.FlushTotal, flushStart);
        }
    }

    private void FlushCoreLocked(Deadline deadline, CancellationToken cancellationToken)
    {
        var pending = new List<StagedFile>();
        try
        {
            var fileGateStart = MetricsDuckProfiler.Timestamp();
            var fileGateEntered = Monitor.TryEnter(this.fileGate, deadline.RemainingMilliseconds);
            MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.FlushFileGateWait, fileGateStart);
            if (!fileGateEntered)
            {
                throw new OperationCanceledException("Timed out waiting for the file publication gate.");
            }

            try
            {
                try
                {
                    foreach (var partition in this.stagedPartitions.Keys
                        .OrderBy(p => p.Table)
                        .ThenBy(p => p.Date)
                        .ThenBy(p => p.Hour))
                    {
                        var copyStart = MetricsDuckProfiler.Timestamp();
                        var stagedFile = this.WritePartitionFileLocked(partition, cancellationToken);
                        MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.FlushCopyPartition, copyStart);
                        pending.Add(stagedFile);
                    }

                    // Once every partition is written, finish publication and the staging truncate
                    // without cancellation so readers and staging cannot diverge at the deadline edge.
                    var publishStart = MetricsDuckProfiler.Timestamp();
                    this.PublishAndResetLocked(pending);
                    MetricsDuckProfiler.RecordSince(MetricsDuckProfileStage.FlushPublishTruncate, publishStart);
                }
                finally
                {
                    foreach (var file in pending)
                    {
                        _ = TryDeleteFile(file.TempPath);
                    }
                }
            }
            finally
            {
                Monitor.Exit(this.fileGate);
            }
        }
        finally
        {
            pending.Clear();
        }
    }

    private StagedFile WritePartitionFileLocked(PartitionKey partition, CancellationToken cancellationToken)
    {
        var partitionDirectory = ParquetPaths.PartitionDirectory(this.dataDirectory, partition);
        Directory.CreateDirectory(partitionDirectory);

        var id = $"{DateTimeOffset.UtcNow:yyyyMMddTHHmmssfffffffZ}-{Guid.NewGuid():N}";
        var finalPath = Path.Combine(partitionDirectory, $"part-{id}.parquet");
        var tempPath = Path.Combine(partitionDirectory, $".part-{id}.parquet.tmp");

        var (start, end) = PartitionBounds(partition);
        var select = BuildPartitionSelect(partition.Table, start, end, this.useArrowMapStaging);
        var copyOptions = this.options.CopyExperiment?.BuildCopyOptionsSuffix() ?? string.Empty;
        var copySql = $"COPY ({select}) TO {DuckDbSql.PathLiteral(tempPath)} (FORMAT PARQUET, COMPRESSION ZSTD{copyOptions});";
        try
        {
            DuckDbSql.Execute(this.connection, copySql, cancellationToken);

            var info = new FileInfo(tempPath);
            if (!info.Exists || info.Length == 0)
            {
                throw new IOException($"DuckDB did not produce a non-empty Parquet file for partition '{partitionDirectory}'.");
            }

            // Flush before the temp can be renamed to its final name during publication,
            // so a power loss cannot persist the rename with torn file contents.
            DuckDbSql.FlushFileToDisk(tempPath);
        }
        catch
        {
            _ = TryDeleteFile(tempPath);
            throw;
        }

        return new StagedFile(partition, tempPath, finalPath);
    }

    private void PublishAndResetLocked(List<StagedFile> pending)
    {
        var published = new List<StagedFile>(pending.Count);
        try
        {
            foreach (var file in pending)
            {
                File.Move(file.TempPath, file.FinalPath);
                published.Add(file);
            }

            this.TruncateStagingLocked();
        }
        catch (Exception primary)
        {
            // Roll back newly published files so staged rows can be retried without creating duplicates.
            // Best-effort deletion can fail (for example, while a reader still holds a file open). Any
            // final file left visible is already committed, so its staged rows are discarded instead of
            // being republished beside it on a later retry.
            var retained = new List<PartitionKey>();
            foreach (var file in published)
            {
                if (!TryDeleteFile(file.FinalPath))
                {
                    retained.Add(file.Partition);
                }
            }

            if (retained.Count > 0)
            {
                try
                {
                    this.DiscardPublishedPartitionsLocked(retained);
                }
                catch (Exception salvageCleanupError)
                {
                    // Preserve the original publish/truncate failure as the primary exception. Record
                    // the cleanup failure and fault the store so retained rows cannot be republished
                    // beside the still-visible final file on a later retry.
                    this.MarkFaultedLocked(
                        "PublishAndResetLocked",
                        "salvage-cleanup-failed",
                        primary,
                        salvageCleanupError,
                        retained.Count);
                }
            }

            throw;
        }

        pending.Clear();
        this.stagedRows = 0;
        this.stagedBytes = 0;
        this.SetFirstStagedAtLocked(null);
        this.stagedPartitions.Clear();
    }

    private void DiscardPublishedPartitionsLocked(List<PartitionKey> partitions)
    {
        var deletes = string.Join(
            " ",
            partitions.Select(static partition =>
            {
                var (start, end) = PartitionBounds(partition);
                return BuildPartitionDelete(partition.Table, start, end);
            }));
        this.ExecuteTransactionLocked("DiscardPublishedPartitionsLocked", deletes);

        foreach (var partition in partitions)
        {
            if (this.stagedPartitions.Remove(partition, out var tally))
            {
                this.stagedRows -= tally.Rows;
                this.stagedBytes -= tally.Bytes;
            }
        }

        this.SetFirstStagedAtLocked(
            this.stagedPartitions.Count == 0
                ? null
                : this.stagedPartitions.Values.Min(static tally => tally.FirstStagedAt));
    }

    private void TruncateStagingLocked()
    {
        var sql = this.options.IncludeExemplars
            ? $"TRUNCATE TABLE {MetricPointsTable}; TRUNCATE TABLE {HistogramsTable}; TRUNCATE TABLE {ExemplarsTable};"
            : $"TRUNCATE TABLE {MetricPointsTable}; TRUNCATE TABLE {HistogramsTable};";
        this.ExecuteTransactionLocked("TruncateStagingLocked", sql);
    }

    private void ExecuteTransactionLocked(string operation, string sql)
    {
        try
        {
            DuckDbSql.Execute(this.connection, "BEGIN TRANSACTION;" + sql + "COMMIT;");
        }
        catch (Exception primary)
        {
            try
            {
                // A failed statement must not leave the connection inside an aborted transaction;
                // roll back so the connection remains usable and cleanup/publication retries are not
                // masked by a transaction-state error.
                DuckDbSql.Execute(this.connection, "ROLLBACK;");
            }
            catch (Exception rollbackError)
            {
                // Preserve the original exception as the primary failure; record the rollback failure
                // and fault the store because the connection transaction state is no longer trusted.
                this.MarkFaultedLocked(operation, "rollback-failed", primary, rollbackError, retainedPartitions: 0);
            }

            throw;
        }
    }

    private void FlushFromStageLocked(string context)
    {
        try
        {
            this.FlushLocked(Deadline.Infinite, CancellationToken.None);
        }
        catch (Exception ex)
        {
            this.RecordFailureLocked("StageAndMaybeFlush", context, ex, isTimeout: ex is OperationCanceledException);
            throw;
        }
    }

    private void ThrowIfFaultedLocked()
    {
        var fault = Volatile.Read(ref this.faultError);
        if (fault is not null)
        {
            ExceptionDispatchInfo.Capture(fault).Throw();
        }
    }

    private void RecordFailureLocked(string operation, string context, Exception exception, bool isTimeout)
    {
        Volatile.Write(ref this.lastFailure, FailureInfo.Create(operation, context, exception));
        this.WriteFailureEvent(operation, context, exception, isTimeout, this.stagedRows, this.stagedBytes, this.IsFaulted);
    }

    private void RecordFailureOutsideLock(string operation, string context, Exception exception, bool isTimeout)
    {
        Volatile.Write(ref this.lastFailure, FailureInfo.Create(operation, context, exception));
        this.WriteFailureEvent(
            operation,
            context,
            exception,
            isTimeout,
            Volatile.Read(ref this.stagedRows),
            Volatile.Read(ref this.stagedBytes),
            this.IsFaulted);
    }

    private void WriteFailureEvent(
        string operation,
        string context,
        Exception exception,
        bool isTimeout,
        long stagedRows,
        long stagedBytes,
        bool faulted)
    {
        MetricsDuckCounters.IncrementFlushFailure();
        var exceptionType = FailureInfo.TypeName(exception);
        if (isTimeout)
        {
            MetricsDuckEventSource.Log.FlushTimedOut(
                operation,
                context,
                exceptionType,
                exception.Message,
                stagedRows,
                stagedBytes);
            this.logger.LogWarning(
                exception,
                "MetricsDuck flush timed out or was canceled: operation={Operation} context={Context} exceptionType={ExceptionType} message={ExceptionMessage} stagedRows={StagedRows} stagedBytes={StagedBytes}",
                operation,
                context,
                exceptionType,
                exception.Message,
                stagedRows,
                stagedBytes);
        }
        else
        {
            MetricsDuckEventSource.Log.FlushFailed(
                operation,
                context,
                exceptionType,
                exception.Message,
                stagedRows,
                stagedBytes,
                faulted);
            this.logger.LogError(
                exception,
                "MetricsDuck flush failed: operation={Operation} context={Context} exceptionType={ExceptionType} message={ExceptionMessage} stagedRows={StagedRows} stagedBytes={StagedBytes} storeFaulted={StoreFaulted}",
                operation,
                context,
                exceptionType,
                exception.Message,
                stagedRows,
                stagedBytes,
                faulted);
        }
    }

    private void MarkFaultedLocked(
        string operation,
        string context,
        Exception primary,
        Exception? cleanup,
        int retainedPartitions)
    {
        // Keep the first primary fault for subsequent calls to rethrow deterministically.
        Interlocked.CompareExchange(ref this.faultError, primary, null);
        if (cleanup is not null)
        {
            Volatile.Write(ref this.cleanupError, cleanup);
        }

        Volatile.Write(ref this.lastFailure, FailureInfo.Create(operation, context, primary));
        if (cleanup is not null)
        {
            MetricsDuckEventSource.Log.CleanupFailed(
                operation,
                FailureInfo.TypeName(primary),
                primary.Message,
                FailureInfo.TypeName(cleanup),
                cleanup.Message,
                retainedPartitions,
                this.stagedRows,
                this.stagedBytes);
            this.logger.LogError(
                primary,
                "MetricsDuck cleanup failed while handling a flush failure: operation={Operation} primaryExceptionType={PrimaryExceptionType} primaryMessage={PrimaryMessage} cleanupExceptionType={CleanupExceptionType} cleanupMessage={CleanupMessage} retainedPartitions={RetainedPartitions} stagedRows={StagedRows} stagedBytes={StagedBytes}; store is faulted",
                operation,
                FailureInfo.TypeName(primary),
                primary.Message,
                FailureInfo.TypeName(cleanup),
                cleanup.Message,
                retainedPartitions,
                this.stagedRows,
                this.stagedBytes);
        }
        else
        {
            this.WriteFailureEvent(operation, context, primary, isTimeout: false, this.stagedRows, this.stagedBytes, faulted: true);
        }
    }

    private static (DateTimeOffset Start, DateTimeOffset End) PartitionBounds(PartitionKey partition)
    {
        var start = new DateTimeOffset(partition.Date.ToDateTime(TimeOnly.MinValue, DateTimeKind.Utc), TimeSpan.Zero);
        if (partition.Hour is { } hour)
        {
            start = start.AddHours(hour);
            return (start, start.AddHours(1));
        }

        return (start, start.AddDays(1));
    }

    private static string BuildPartitionSelect(MetricTable table, DateTimeOffset start, DateTimeOffset end, bool mapStaging)
    {
        var where = $"WHERE ts_utc >= {DuckDbSql.TimestampLiteral(start)} AND ts_utc < {DuckDbSql.TimestampLiteral(end)}";
        var attributes = mapStaging ? "attributes" : "map(attribute_keys, attribute_values) AS attributes";
        var resourceAttributes = mapStaging ? "resource_attrs" : "map(resource_keys, resource_values) AS resource_attrs";
        var filteredAttributes = mapStaging ? "filtered_attributes" : "map(filtered_keys, filtered_values) AS filtered_attributes";
        return table switch
        {
            MetricTable.MetricPoints => $"""
                SELECT ts_utc,
                       metric_name,
                       metric_unit,
                       instrument_kind,
                       temporality,
                       value_double,
                       {attributes},
                       {resourceAttributes},
                       is_overflow
                FROM {MetricPointsTable}
                {where}
                """,
            MetricTable.Histograms => $"""
                SELECT ts_utc,
                       metric_name,
                       metric_unit,
                       temporality,
                       count,
                       sum_double,
                       min_double,
                       max_double,
                       explicit_bounds,
                       bucket_counts,
                       exp_scale,
                       exp_zero_count,
                       pos_offset,
                       pos_counts,
                       neg_offset,
                       neg_counts,
                       {attributes},
                       {resourceAttributes},
                       is_overflow
                FROM {HistogramsTable}
                {where}
                """,
            MetricTable.Exemplars => $"""
                SELECT ts_utc,
                       metric_name,
                       value_double,
                       trace_id,
                       span_id,
                       {filteredAttributes}
                FROM {ExemplarsTable}
                {where}
                """,
            _ => throw new ArgumentOutOfRangeException(nameof(table), table, "Unknown metric table."),
        };
    }

    private static string BuildPartitionDelete(MetricTable table, DateTimeOffset start, DateTimeOffset end)
    {
        var tableName = table switch
        {
            MetricTable.MetricPoints => MetricPointsTable,
            MetricTable.Histograms => HistogramsTable,
            MetricTable.Exemplars => ExemplarsTable,
            _ => throw new ArgumentOutOfRangeException(nameof(table), table, "Unknown metric table."),
        };
        var where = $"WHERE ts_utc >= {DuckDbSql.TimestampLiteral(start)} AND ts_utc < {DuckDbSql.TimestampLiteral(end)}";
        return $"DELETE FROM {tableName} {where};";
    }

    private void CloseAppendersLocked()
    {
        var current = this.appenders;
        this.appenders = null;
        if (current is null)
        {
            return;
        }

        Exception? firstError = null;
        if (current.Points is not null)
        {
            CloseOne(current.Points, ref firstError);
        }

        if (current.Histograms is not null)
        {
            CloseOne(current.Histograms, ref firstError);
        }

        if (current.Exemplars is not null)
        {
            CloseOne(current.Exemplars, ref firstError);
        }

        if (firstError is not null)
        {
            ExceptionDispatchInfo.Capture(firstError).Throw();
        }
    }

    private void DiscardAppendersLocked()
    {
        var current = this.appenders;
        this.appenders = null;
        if (current is null)
        {
            return;
        }

        DisposeIgnoringErrors(current.Points);
        DisposeIgnoringErrors(current.Histograms);
        DisposeIgnoringErrors(current.Exemplars);
    }

#pragma warning disable IDISP007 // Callers transfer ownership of appenders to these cleanup helpers after removing them from this.appenders.
    private static void CloseOne(DuckDBAppender appender, ref Exception? firstError)
    {
        try
        {
            appender.Dispose();
        }
        catch (Exception ex)
        {
            firstError ??= ex;
        }
    }

    private static void DisposeIgnoringErrors(DuckDBAppender? appender)
    {
        if (appender is null)
        {
            return;
        }

        try
        {
            appender.Dispose();
        }
        catch
        {
            // Best-effort cleanup while another failure is already being reported.
        }
    }

    private static void DisposeArrowAppenders(
        DuckDBArrowAppender? points,
        DuckDBArrowAppender? histograms,
        DuckDBArrowAppender? exemplars,
        ref Exception? firstError)
    {
        DisposeArrowAppender(points, ref firstError);
        DisposeArrowAppender(histograms, ref firstError);
        DisposeArrowAppender(exemplars, ref firstError);
    }

    private static void DisposeArrowAppender(DuckDBArrowAppender? appender, ref Exception? firstError)
    {
        if (appender is null)
        {
            return;
        }

        try
        {
            appender.Dispose();
        }
        catch (Exception ex)
        {
            firstError ??= ex;
        }
    }
#pragma warning restore IDISP007

    private static bool TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }

            return true;
        }
        catch
        {
            // Temporary or rolled-back files are best-effort cleanup.
            return false;
        }
    }

    private sealed record Appenders(DuckDBAppender? Points, DuckDBAppender? Histograms, DuckDBAppender? Exemplars);

    private readonly record struct StagedPartitionTally(long Rows, long Bytes, DateTimeOffset FirstStagedAt);

    private readonly record struct StagedPartitionDelta(long Rows, long Bytes);

    private sealed record StagedFile(PartitionKey Partition, string TempPath, string FinalPath);
}
