using System.Runtime.ExceptionServices;
using DuckDB.NET.Data;

namespace MetricsDuck.Internal;

internal enum StageStatus
{
    Success,
    Backpressure,
}

/// <summary>
/// Owns the private in-memory DuckDB staging database, its appenders, and the Parquet flush that
/// publishes immutable fragments. All members are thread-safe. The staging database file is never
/// opened by any other process, which is what keeps readers free of DuckDB file-lock contention.
/// </summary>
internal sealed class DuckDbMetricStore : IDisposable
{
    private const string MetricPointsTable = "stage_metric_points";
    private const string HistogramsTable = "stage_histograms";
    private const string ExemplarsTable = "stage_exemplars";

    private readonly Lock gate = new();
    private readonly object fileGate = new();
    private readonly DuckDbMetricExporterOptions options;
    private readonly string dataDirectory;
    private readonly DuckDBConnection connection;
    private readonly HashSet<PartitionKey> dirtyPartitions = [];
    private Appenders? appenders;
    private bool disposed;

    private long stagedRows;
    private long stagedBytes;
    private DateTimeOffset? firstStagedAt;

    public DuckDbMetricStore(DuckDbMetricExporterOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();

        this.options = options;
        this.dataDirectory = Path.GetFullPath(options.DataDirectory);
        Directory.CreateDirectory(this.dataDirectory);

        this.connection = new DuckDBConnection("Data Source=:memory:");
        try
        {
            this.connection.Open();
            DuckDbSql.Execute(this.connection, BuildSchemaSql(includeExemplars: options.IncludeExemplars));
        }
        catch
        {
            this.connection.Dispose();
            throw;
        }
    }

    public object FileGate => this.fileGate;

    public string DataDirectory => this.dataDirectory;

    internal int StagedRowCount
    {
        get
        {
            lock (this.gate)
            {
                return checked((int)this.stagedRows);
            }
        }
    }

    internal long StagedBytes
    {
        get
        {
            lock (this.gate)
            {
                return this.stagedBytes;
            }
        }
    }

    public StageStatus StageAndMaybeFlush(MetricBatch batch, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(batch);

        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);

            if (batch.IsEmpty)
            {
                // Periodic readers still call Export for empty collections. Honor the age trigger
                // for rows that were staged by an earlier export even when no new rows arrive.
                if (this.IsFlushDue(now))
                {
                    this.FlushLocked();
                }

                return StageStatus.Success;
            }

            if (!this.HasCapacity(batch))
            {
                if (this.stagedRows > 0)
                {
                    // Make room before applying backpressure. If this flush fails, the exception propagates
                    // and the incoming batch is not appended.
                    this.FlushLocked();
                }

                if (!this.HasCapacity(batch))
                {
                    return StageStatus.Backpressure;
                }
            }

            try
            {
                this.AppendBatchLocked(batch, now);
            }
            catch
            {
                // The appender is faulted after a failed append; completed rows stay in the staging table.
                // Drop the appender so the next export (or flush) starts with a fresh one.
                this.DiscardAppendersLocked();
                throw;
            }

            if (this.IsFlushDue(now))
            {
                this.FlushLocked();
            }

            return StageStatus.Success;
        }
    }

    public void Flush()
    {
        lock (this.gate)
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            this.FlushLocked();
        }
    }

    /// <summary>
    /// Attempts to flush pending rows while waiting at most <paramref name="timeoutMilliseconds"/>
    /// for an in-progress export or flush to release the staging lock.
    /// </summary>
    public bool TryFlush(int timeoutMilliseconds)
    {
        if (!this.gate.TryEnter(timeoutMilliseconds))
        {
            return false;
        }

        try
        {
            ObjectDisposedException.ThrowIf(this.disposed, this);
            this.FlushLocked();
            return true;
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
    /// <param name="timeoutMilliseconds">Maximum time to wait for the staging lock.</param>
    /// <param name="completed">
    /// <see langword="true"/> when the final flush/disposal ran; <see langword="false"/> when the lock
    /// wait timed out and the store remains open for a later retry.
    /// </param>
    public bool TryFlushAndDispose(int timeoutMilliseconds, out bool completed)
    {
        completed = false;
        if (!this.gate.TryEnter(timeoutMilliseconds))
        {
            return false;
        }

        try
        {
            if (this.disposed)
            {
                completed = true;
                return true;
            }

            var success = true;
            try
            {
                this.FlushLocked();
            }
            catch (Exception)
            {
                success = false;
            }
            finally
            {
                this.disposed = true;
                this.DiscardAppendersLocked();
                try
                {
                    this.connection.Dispose();
                }
                catch (Exception)
                {
                    success = false;
                }

                completed = true;
            }

            return success;
        }
        finally
        {
            this.gate.Exit();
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
            this.connection.Dispose();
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
                resource_values VARCHAR[] NOT NULL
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

    private Appenders EnsureAppendersLocked()
    {
        if (this.appenders is not null)
        {
            return this.appenders;
        }

#pragma warning disable IDISP001 // Appenders are stored in this.appenders and disposed by CloseAppendersLocked, DiscardAppendersLocked, or the catch below.
        DuckDBAppender? points = null;
        DuckDBAppender? histograms = null;
        DuckDBAppender? exemplars = null;

        try
        {
            points = this.connection.CreateAppender(MetricPointsTable);
            histograms = this.connection.CreateAppender(HistogramsTable);
            if (this.options.IncludeExemplars)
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
        var writers = this.EnsureAppendersLocked();

        foreach (var record in batch.Points)
        {
            writers.Points.AppendRow(record, static (row, r) =>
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

            this.RecordStaged(MetricTable.MetricPoints, record.Timestamp, ByteEstimate.For(record), now);
        }

        foreach (var record in batch.Histograms)
        {
            writers.Histograms.AppendRow(record, static (row, r) =>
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
            });

            this.RecordStaged(MetricTable.Histograms, record.Timestamp, ByteEstimate.For(record), now);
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

                this.RecordStaged(MetricTable.Exemplars, record.Timestamp, ByteEstimate.For(record), now);
            }
        }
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

    private void RecordStaged(MetricTable table, DateTimeOffset timestamp, long estimatedBytes, DateTimeOffset now)
    {
        this.firstStagedAt ??= now;
        this.stagedRows++;
        this.stagedBytes += estimatedBytes;
        this.dirtyPartitions.Add(PartitionKey.From(table, timestamp, this.options.PartitionByHour));
    }

    private void FlushLocked()
    {
        this.CloseAppendersLocked();

        if (this.stagedRows == 0 && this.dirtyPartitions.Count == 0)
        {
            this.firstStagedAt = null;
            return;
        }

        var pending = new List<StagedFile>();
        try
        {
            lock (this.fileGate)
            {
                try
                {
                    foreach (var partition in this.dirtyPartitions
                        .OrderBy(p => p.Table)
                        .ThenBy(p => p.Date)
                        .ThenBy(p => p.Hour))
                    {
                        pending.Add(this.WritePartitionFileLocked(partition));
                    }

                    this.PublishAndResetLocked(pending);
                }
                finally
                {
                    foreach (var file in pending)
                    {
                        TryDeleteFile(file.TempPath);
                    }
                }
            }
        }
        finally
        {
            pending.Clear();
        }
    }

    private StagedFile WritePartitionFileLocked(PartitionKey partition)
    {
        var partitionDirectory = ParquetPaths.PartitionDirectory(this.dataDirectory, partition);
        Directory.CreateDirectory(partitionDirectory);

        var id = $"{DateTimeOffset.UtcNow:yyyyMMddTHHmmssfffffffZ}-{Guid.NewGuid():N}";
        var finalPath = Path.Combine(partitionDirectory, $"part-{id}.parquet");
        var tempPath = Path.Combine(partitionDirectory, $".part-{id}.parquet.tmp");

        var (start, end) = PartitionBounds(partition);
        var select = BuildPartitionSelect(partition.Table, start, end);
        var copySql = $"COPY ({select}) TO {DuckDbSql.PathLiteral(tempPath)} (FORMAT PARQUET, COMPRESSION ZSTD);";
        DuckDbSql.Execute(this.connection, copySql);

        var info = new FileInfo(tempPath);
        if (!info.Exists || info.Length == 0)
        {
            throw new IOException($"DuckDB did not produce a non-empty Parquet file for partition '{partitionDirectory}'.");
        }

        return new StagedFile(tempPath, finalPath);
    }

    private void PublishAndResetLocked(List<StagedFile> pending)
    {
        var published = new List<string>(pending.Count);
        try
        {
            foreach (var file in pending)
            {
                File.Move(file.TempPath, file.FinalPath);
                published.Add(file.FinalPath);
            }

            this.TruncateStagingLocked();
        }
        catch
        {
            // Roll back newly published files so staged rows can be retried without creating duplicates.
            foreach (var path in published)
            {
                TryDeleteFile(path);
            }

            throw;
        }

        pending.Clear();
        this.stagedRows = 0;
        this.stagedBytes = 0;
        this.firstStagedAt = null;
        this.dirtyPartitions.Clear();
    }

    private void TruncateStagingLocked()
    {
        var sql = this.options.IncludeExemplars
            ? $"TRUNCATE TABLE {MetricPointsTable}; TRUNCATE TABLE {HistogramsTable}; TRUNCATE TABLE {ExemplarsTable};"
            : $"TRUNCATE TABLE {MetricPointsTable}; TRUNCATE TABLE {HistogramsTable};";

        DuckDbSql.Execute(this.connection, "BEGIN TRANSACTION;" + sql + "COMMIT;");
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

    private static string BuildPartitionSelect(MetricTable table, DateTimeOffset start, DateTimeOffset end)
    {
        var where = $"WHERE ts_utc >= {DuckDbSql.TimestampLiteral(start)} AND ts_utc < {DuckDbSql.TimestampLiteral(end)}";
        return table switch
        {
            MetricTable.MetricPoints => $"""
                SELECT ts_utc,
                       metric_name,
                       metric_unit,
                       instrument_kind,
                       temporality,
                       value_double,
                       map(attribute_keys, attribute_values) AS attributes,
                       map(resource_keys, resource_values) AS resource_attrs,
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
                       map(attribute_keys, attribute_values) AS attributes,
                       map(resource_keys, resource_values) AS resource_attrs
                FROM {HistogramsTable}
                {where}
                """,
            MetricTable.Exemplars => $"""
                SELECT ts_utc,
                       metric_name,
                       value_double,
                       trace_id,
                       span_id,
                       map(filtered_keys, filtered_values) AS filtered_attributes
                FROM {ExemplarsTable}
                {where}
                """,
            _ => throw new ArgumentOutOfRangeException(nameof(table), table, "Unknown metric table."),
        };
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
        CloseOne(current.Points, ref firstError);
        CloseOne(current.Histograms, ref firstError);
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
#pragma warning restore IDISP007

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch
        {
            // Temporary or rolled-back files are best-effort cleanup.
        }
    }

    private sealed record Appenders(DuckDBAppender Points, DuckDBAppender Histograms, DuckDBAppender? Exemplars);

    private sealed record StagedFile(string TempPath, string FinalPath);
}
