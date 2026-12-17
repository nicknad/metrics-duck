using MetricsDuck.Internal;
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
/// </remarks>
public sealed class DuckDbMetricExporter : BaseExporter<Metric>
{
    private readonly Lock lifecycleGate = new();
    private readonly DuckDbMetricExporterOptions options;
    private readonly DuckDbMetricStore store;
    private readonly ParquetMaintenanceService maintenance;
    private bool disposed;
    private bool storeFinalized;
    private bool finalFlushSucceeded;

    /// <summary>
    /// Initializes a new instance of the <see cref="DuckDbMetricExporter"/> class.
    /// </summary>
    /// <param name="options">Exporter options. The options are validated and must specify a data directory.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The options are invalid.</exception>
    public DuckDbMetricExporter(DuckDbMetricExporterOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var snapshot = options.Snapshot();
        snapshot.Validate();

        this.options = snapshot;
        this.store = new DuckDbMetricStore(snapshot);
        try
        {
            this.maintenance = new ParquetMaintenanceService(snapshot, this.store.FileGate);
            this.maintenance.Start();
        }
        catch
        {
            this.store.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Gets the absolute directory that receives the Parquet tables.
    /// </summary>
    public string DataDirectory => this.store.DataDirectory;

    /// <inheritdoc/>
    public override ExportResult Export(in Batch<Metric> batch)
    {
        using var suppressionScope = SuppressInstrumentationScope.Begin();

        if (Volatile.Read(ref this.disposed))
        {
            return ExportResult.Failure;
        }

        try
        {
            var resource = this.ParentProvider.GetResource();
            var materialized = MetricBatchMaterializer.Materialize(batch, resource, this.options.IncludeExemplars);
            var status = this.store.StageAndMaybeFlush(materialized, DateTimeOffset.UtcNow);
            return status == StageStatus.Success ? ExportResult.Success : ExportResult.Failure;
        }
        catch (Exception)
        {
            // The OpenTelemetry SDK must keep running when storage or I/O fails. Staged rows that were
            // already appended remain available for the next threshold, ForceFlush, or shutdown attempt.
            return ExportResult.Failure;
        }
    }

    /// <inheritdoc/>
    protected override bool OnForceFlush(int timeoutMilliseconds)
    {
        var deadline = StartDeadline(timeoutMilliseconds);
        try
        {
            if (!this.lifecycleGate.TryEnter(RemainingMilliseconds(deadline)))
            {
                return false;
            }

            try
            {
                if (this.storeFinalized)
                {
                    return this.finalFlushSucceeded;
                }

                return this.store.TryFlush(RemainingMilliseconds(deadline));
            }
            finally
            {
                this.lifecycleGate.Exit();
            }
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <inheritdoc/>
    protected override bool OnShutdown(int timeoutMilliseconds)
    {
        return this.ShutdownCore(timeoutMilliseconds);
    }

    /// <inheritdoc/>
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _ = this.ShutdownCore(Timeout.Infinite);
        }

        base.Dispose(disposing);
    }

    private bool ShutdownCore(int timeoutMilliseconds)
    {
        var deadline = StartDeadline(timeoutMilliseconds);
        try
        {
            if (!this.lifecycleGate.TryEnter(RemainingMilliseconds(deadline)))
            {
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
                        RemainingMilliseconds(deadline),
                        out var completed);
                    if (!completed)
                    {
                        return false;
                    }

                    this.storeFinalized = true;
                    this.finalFlushSucceeded = flushSucceeded;
                }

                var maintenanceStopped = this.maintenance.WaitForStop(RemainingMilliseconds(deadline));
                return this.finalFlushSucceeded && maintenanceStopped;
            }
            finally
            {
                this.lifecycleGate.Exit();
            }
        }
        catch (Exception)
        {
            return false;
        }
    }

    private static long StartDeadline(int timeoutMilliseconds)
    {
        return timeoutMilliseconds == Timeout.Infinite
            ? long.MaxValue
            : Environment.TickCount64 + timeoutMilliseconds;
    }

    private static int RemainingMilliseconds(long deadline)
    {
        if (deadline == long.MaxValue)
        {
            return Timeout.Infinite;
        }

        var remaining = deadline - Environment.TickCount64;
        if (remaining <= 0)
        {
            return 0;
        }

        return remaining > int.MaxValue ? int.MaxValue : (int)remaining;
    }
}
