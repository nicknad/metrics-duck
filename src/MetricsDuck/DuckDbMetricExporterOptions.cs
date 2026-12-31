using MetricsDuck.Internal;
using Microsoft.Extensions.Logging;
using OpenTelemetry.Metrics;

namespace MetricsDuck;

/// <summary>
/// Configuration for <see cref="DuckDbMetricExporter"/> and its Parquet maintenance service.
/// </summary>
public sealed class DuckDbMetricExporterOptions
{
    /// <summary>
    /// Gets or sets the directory that receives the hive-partitioned Parquet tables
    /// (<c>otel_metric_points</c>, <c>otel_histograms</c>, and optionally <c>otel_exemplars</c>).
    /// Relative paths are resolved against the current working directory. This value is required.
    /// </summary>
    public string DataDirectory { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the interval, in milliseconds, used by the <see cref="PeriodicExportingMetricReader"/>
    /// created by <see cref="DuckDbMetricExporterExtensions.AddDuckDbExporter(MeterProviderBuilder, Action{DuckDbMetricExporterOptions})"/>. Defaults to 10,000 ms.
    /// </summary>
    public int ExportIntervalMilliseconds { get; set; } = 10_000;

    /// <summary>
    /// Gets or sets the timeout, in milliseconds, used by the <see cref="PeriodicExportingMetricReader"/>
    /// created by <see cref="DuckDbMetricExporterExtensions.AddDuckDbExporter(MeterProviderBuilder, Action{DuckDbMetricExporterOptions})"/>. Defaults to 10,000 ms.
    /// </summary>
    public int ExportTimeoutMilliseconds { get; set; } = 10_000;

    /// <summary>
    /// Gets or sets the temporality preference assigned to the <see cref="PeriodicExportingMetricReader"/>
    /// created by <see cref="DuckDbMetricExporterExtensions.AddDuckDbExporter(MeterProviderBuilder, Action{DuckDbMetricExporterOptions})"/>. Defaults to
    /// <see cref="MetricReaderTemporalityPreference.Cumulative"/>.
    /// </summary>
    public MetricReaderTemporalityPreference TemporalityPreference { get; set; } = MetricReaderTemporalityPreference.Cumulative;

    /// <summary>
    /// Gets or sets an optional maximum number of metric points per export batch for the
    /// <see cref="PeriodicExportingMetricReader"/> created by
    /// <see cref="DuckDbMetricExporterExtensions.AddDuckDbExporter(MeterProviderBuilder, Action{DuckDbMetricExporterOptions})"/>. <see langword="null"/> disables splitting.
    /// </summary>
    public int? MaxExportBatchSize { get; set; }

    /// <summary>
    /// Gets or sets the maximum age of staged rows before an export triggers a Parquet flush.
    /// Defaults to 30 seconds.
    /// </summary>
    public TimeSpan FlushAge { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the number of staged rows that triggers a Parquet flush. Defaults to 100,000 rows.
    /// </summary>
    public int FlushRowThreshold { get; set; } = 100_000;

    /// <summary>
    /// Gets or sets an estimated staged-payload byte threshold that triggers a Parquet flush.
    /// Set to <c>0</c> to disable byte-based flushing. Defaults to 64 MiB.
    /// </summary>
    public long FlushByteThreshold { get; set; } = 64L * 1024 * 1024;

    /// <summary>
    /// Gets or sets the hard cap on staged rows. When a new batch would exceed the cap, the exporter first
    /// attempts to flush; if that fails or is still not enough, the incoming batch is rejected with
    /// <see cref="OpenTelemetry.ExportResult.Failure"/>. Defaults to 500,000 rows. Must be at least
    /// <see cref="FlushRowThreshold"/>.
    /// </summary>
    public int MaxStagedRows { get; set; } = 500_000;

    /// <summary>
    /// Gets or sets the hard cap, in estimated payload bytes, on staged data. This bounds the in-memory
    /// staging database when disk or Parquet writes stall. Defaults to 256 MiB. Must be positive and at least
    /// <see cref="FlushByteThreshold"/> when byte flushing is enabled.
    /// </summary>
    public long MaxStagedBytes { get; set; } = 256L * 1024 * 1024;

    /// <summary>
    /// Gets or sets a value indicating whether partitions include an <c>hour=H</c> level (0–23) below
    /// <c>date=YYYY-MM-DD</c>. Defaults to <see langword="false"/> (daily partitions).
    /// </summary>
    public bool PartitionByHour { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether exemplars are written to the optional
    /// <c>otel_exemplars</c> table. Defaults to <see langword="true"/>.
    /// </summary>
    public bool IncludeExemplars { get; set; } = true;

    /// <summary>
    /// Gets or sets how often the background maintenance pass compacts small Parquet files and enforces
    /// retention. Defaults to 15 minutes.
    /// </summary>
    public TimeSpan CompactionInterval { get; set; } = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Gets or sets the minimum age of Parquet fragments before compaction may rewrite them.
    /// Defaults to 10 minutes.
    /// </summary>
    public TimeSpan CompactionMinAge { get; set; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Gets or sets the target size, in bytes, of compacted Parquet files. Groups are formed greedily so a
    /// compacted file normally stays at or below this size, except that at least two fragments are always
    /// combined when possible. Defaults to 128 MiB.
    /// </summary>
    public long CompactionTargetFileBytes { get; set; } = 128L * 1024 * 1024;

    /// <summary>
    /// Gets or sets how long partitions are retained. Expired <c>date=YYYY-MM-DD</c> directories are deleted
    /// as whole directories rather than by rewriting Parquet files. Defaults to 14 days.
    /// </summary>
    public TimeSpan RetentionPeriod { get; set; } = TimeSpan.FromDays(14);

    /// <summary>
    /// Gets or sets a value indicating whether the background compaction and retention timer runs.
    /// Even when disabled, retention and orphan recovery run when the exporter starts, and maintenance can
    /// still be triggered with <see cref="DuckDbMetricExporter.RunMaintenanceOnce(CancellationToken)"/>.
    /// Defaults to <see langword="true"/>.
    /// </summary>
    public bool EnableBackgroundMaintenance { get; set; } = true;

    /// <summary>
    /// Gets or sets how long the exporter must receive only empty export batches before it emits a
    /// one-time idle warning (naming the resolved data directory, temporality, and the meter names
    /// captured from the first export batch). <see langword="null"/> (the default) derives the window
    /// as the greater of 5 minutes and 20 times <see cref="ExportIntervalMilliseconds"/>.
    /// <see cref="TimeSpan.Zero"/> disables the warning. A non-empty export rearms the check.
    /// </summary>
    public TimeSpan? IdleExportWarningWindow { get; set; }

    /// <summary>
    /// Gets or sets an optional logger factory used for diagnostics under the <c>MetricsDuck</c> logger
    /// category. When <see langword="null"/> and the exporter is registered through
    /// <see cref="DuckDbMetricExporterExtensions.AddDuckDbExporter(MeterProviderBuilder, Action{DuckDbMetricExporterOptions})"/>
    /// (including the <c>IServiceCollection</c> overload), the application's <see cref="ILoggerFactory"/>
    /// from DI is resolved automatically and an explicitly set factory always wins; to keep diagnostics
    /// out of the host pipeline, set an explicit factory or filter out the <c>MetricsDuck</c> category.
    /// With direct construction (or a non-DI <see cref="MeterProviderBuilder"/>) and no factory set,
    /// diagnostics are only written to the <c>MetricsDuck</c>
    /// <see cref="System.Diagnostics.Tracing.EventSource"/>.
    /// </summary>
    public ILoggerFactory? LoggerFactory { get; set; }

    internal DuckDbCopyExperimentOptions? CopyExperiment { get; set; }

    internal bool UseArrowMapStaging { get; set; }

    internal bool UseOffThreadFlushExperiment { get; set; }

    internal bool UsePrecomputedRowMetadata { get; set; }

    internal bool UseLazyAppenders { get; set; }

    internal DuckDbMetricExporterOptions Snapshot() => new()
    {
        DataDirectory = this.DataDirectory,
        ExportIntervalMilliseconds = this.ExportIntervalMilliseconds,
        ExportTimeoutMilliseconds = this.ExportTimeoutMilliseconds,
        TemporalityPreference = this.TemporalityPreference,
        MaxExportBatchSize = this.MaxExportBatchSize,
        FlushAge = this.FlushAge,
        FlushRowThreshold = this.FlushRowThreshold,
        FlushByteThreshold = this.FlushByteThreshold,
        MaxStagedRows = this.MaxStagedRows,
        MaxStagedBytes = this.MaxStagedBytes,
        PartitionByHour = this.PartitionByHour,
        IncludeExemplars = this.IncludeExemplars,
        CompactionInterval = this.CompactionInterval,
        CompactionMinAge = this.CompactionMinAge,
        CompactionTargetFileBytes = this.CompactionTargetFileBytes,
        RetentionPeriod = this.RetentionPeriod,
        EnableBackgroundMaintenance = this.EnableBackgroundMaintenance,
        IdleExportWarningWindow = this.IdleExportWarningWindow,
        LoggerFactory = this.LoggerFactory,
        CopyExperiment = this.CopyExperiment,
        UseArrowMapStaging = this.UseArrowMapStaging,
        UseOffThreadFlushExperiment = this.UseOffThreadFlushExperiment,
        UsePrecomputedRowMetadata = this.UsePrecomputedRowMetadata,
        UseLazyAppenders = this.UseLazyAppenders,
    };

#pragma warning disable MA0015 // Validate has no parameters; property names are reported as paramName so option errors identify the failing option.
    internal void Validate()
    {
        if (string.IsNullOrWhiteSpace(this.DataDirectory))
        {
            throw new ArgumentException("DataDirectory must be set.", nameof(this.DataDirectory));
        }

        if (this.DataDirectory.IndexOfAny(['*', '?', '[', ']', '{', '}']) >= 0)
        {
            throw new ArgumentException(
                "DataDirectory must not contain glob characters (*, ?, [, ], {, }) because dataset paths are passed to DuckDB read_parquet globs during compaction.",
                nameof(this.DataDirectory));
        }

        if (this.ExportIntervalMilliseconds <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.ExportIntervalMilliseconds), this.ExportIntervalMilliseconds, "ExportIntervalMilliseconds must be positive.");
        }

        if (this.ExportTimeoutMilliseconds <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.ExportTimeoutMilliseconds), this.ExportTimeoutMilliseconds, "ExportTimeoutMilliseconds must be positive.");
        }

        if (this.MaxExportBatchSize is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.MaxExportBatchSize), this.MaxExportBatchSize, "MaxExportBatchSize must be positive when set.");
        }

        if (this.FlushAge < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(this.FlushAge), this.FlushAge, "FlushAge cannot be negative.");
        }

        if (this.FlushRowThreshold <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.FlushRowThreshold), this.FlushRowThreshold, "FlushRowThreshold must be positive.");
        }

        if (this.FlushByteThreshold < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.FlushByteThreshold), this.FlushByteThreshold, "FlushByteThreshold cannot be negative.");
        }

        if (this.MaxStagedRows < this.FlushRowThreshold)
        {
            throw new ArgumentOutOfRangeException(nameof(this.MaxStagedRows), this.MaxStagedRows, "MaxStagedRows must be at least FlushRowThreshold.");
        }

        if (this.MaxStagedBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.MaxStagedBytes), this.MaxStagedBytes, "MaxStagedBytes must be positive.");
        }

        if (this.FlushByteThreshold > 0 && this.MaxStagedBytes < this.FlushByteThreshold)
        {
            throw new ArgumentOutOfRangeException(nameof(this.MaxStagedBytes), this.MaxStagedBytes, "MaxStagedBytes must be at least FlushByteThreshold when byte-based flushing is enabled.");
        }

        if (this.CompactionInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(this.CompactionInterval), this.CompactionInterval, "CompactionInterval must be positive.");
        }

        if (this.CompactionInterval > TimeSpan.FromMilliseconds(uint.MaxValue))
        {
            throw new ArgumentOutOfRangeException(nameof(this.CompactionInterval), this.CompactionInterval, "CompactionInterval must not exceed the maximum PeriodicTimer period (~49.7 days).");
        }

        if (this.CompactionMinAge < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(this.CompactionMinAge), this.CompactionMinAge, "CompactionMinAge cannot be negative.");
        }

        if (this.CompactionTargetFileBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.CompactionTargetFileBytes), this.CompactionTargetFileBytes, "CompactionTargetFileBytes must be positive.");
        }

        if (this.RetentionPeriod <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(this.RetentionPeriod), this.RetentionPeriod, "RetentionPeriod must be positive.");
        }

        if (this.IdleExportWarningWindow is { } idleWindow && idleWindow < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(this.IdleExportWarningWindow), this.IdleExportWarningWindow, "IdleExportWarningWindow cannot be negative; use TimeSpan.Zero to disable the idle warning.");
        }

        this.CopyExperiment?.Validate();
    }
#pragma warning restore MA0015
}
