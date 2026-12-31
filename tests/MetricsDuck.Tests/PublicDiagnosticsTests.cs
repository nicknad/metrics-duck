using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MetricsDuck;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

[Collection("MetricsDuckEventSource")]
public sealed class PublicDiagnosticsTests
{
    [Fact]
    public async Task GetStatus_ReflectsStagedFinalizedAndFailureState()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var initial = exporter.GetStatus();
        Assert.Equal(0, initial.StagedRows);
        Assert.Equal(0, initial.StagedBytes);
        Assert.False(initial.IsFaulted);
        Assert.False(initial.IsFinalized);
        Assert.False(initial.FinalFlushSucceeded);
        Assert.Null(initial.LastFailure);

        var meterName = TestProvider.NewMeterName("status");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.status").Add(5);

        Assert.True(provider.ForceFlush());
        var staged = exporter.GetStatus();
        Assert.Equal(1, staged.StagedRows);
        Assert.True(staged.StagedBytes > 0);
        Assert.False(staged.IsFinalized);
        Assert.Null(staged.LastFailure);

        Assert.True(exporter.ForceFlush());
        var flushed = exporter.GetStatus();
        Assert.Equal(0, flushed.StagedRows);
        Assert.Equal(0, flushed.StagedBytes);
        Assert.False(flushed.IsFinalized);

#pragma warning disable IDISP016 // Finalized status is inspected after explicit disposal.
#pragma warning disable IDISP017 // Explicit disposal is the finalization action under test.
        exporter.Dispose();
#pragma warning restore IDISP017
        var finalized = exporter.GetStatus();
        Assert.True(finalized.IsFinalized);
        Assert.True(finalized.FinalFlushSucceeded);
        Assert.Equal(0, finalized.StagedRows);
#pragma warning restore IDISP016

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public void ForceFlushFailure_UpdatesStatusAndWritesLogger()
    {
        using var temp = new TempDirectory();
        var logFactory = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
            LoggerFactory = logFactory,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("status-failure");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.status_failure").Add(1);
        Assert.True(provider.ForceFlush());

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");

        var before = DateTimeOffset.UtcNow;
        Assert.False(exporter.ForceFlush());
        var after = DateTimeOffset.UtcNow;

        var status = exporter.GetStatus();
        Assert.Equal(1, status.StagedRows);
        Assert.False(status.IsFaulted);
        Assert.False(status.IsFinalized);
        var failure = Assert.IsType<DuckDbMetricFailure>(status.LastFailure);
        Assert.Equal("ForceFlush", failure.Operation);
        Assert.Equal("force-flush-threw", failure.Context);
        Assert.Equal("System.IO.IOException", failure.ExceptionType);
        Assert.False(string.IsNullOrWhiteSpace(failure.ExceptionMessage));
        Assert.InRange(failure.OccurredAtUtc, before, after);

        var errorEntries = logFactory.Entries.Where(entry => entry.Level == LogLevel.Error).ToArray();
        Assert.Contains(errorEntries, entry =>
            string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal)
            && entry.Message.Contains("TryFlush", StringComparison.Ordinal)
            && entry.Message.Contains("flush failed", StringComparison.Ordinal)
            && entry.Exception is IOException);
        Assert.Contains(errorEntries, entry =>
            string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal)
            && entry.Message.Contains("ForceFlush", StringComparison.Ordinal)
            && entry.Message.Contains("operation failed", StringComparison.Ordinal)
            && entry.Exception is IOException);

        File.Delete(blocker);
        Assert.True(exporter.ForceFlush());
        var recovered = exporter.GetStatus();
        Assert.Equal(0, recovered.StagedRows);
        Assert.NotNull(recovered.LastFailure);
    }

    [Fact]
    public void RunMaintenanceOnce_CompactionFailure_ReportsResultStatusLoggerAndEventSource()
    {
        using var temp = new TempDirectory();
        var logFactory = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            CompactionMinAge = TimeSpan.Zero,
            CompactionTargetFileBytes = 1024 * 1024,
            EnableBackgroundMaintenance = false,
            LoggerFactory = logFactory,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var partition = Path.Combine(
            temp.Path,
            MetricsDuckSchema.Tables.MetricPoints,
            $"date={DateOnly.FromDateTime(DateTime.UtcNow).ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture)}",
            "hour=0");
        Directory.CreateDirectory(partition);
        var oldTimestamp = DateTime.UtcNow.AddMinutes(-30);
        for (var i = 0; i < 2; i++)
        {
            var path = Path.Combine(partition, $"part-{i}.parquet");
            File.WriteAllText(path, "not a parquet file");
            File.SetLastWriteTimeUtc(path, oldTimestamp);
        }

        using var listener = new RecordingEventListener();
        var result = exporter.RunMaintenanceOnce();

        var error = Assert.IsType<DuckDbMetricFailure>(result.Error);
        Assert.False(result.Canceled);
        Assert.Equal("Compaction", error.Operation);
        Assert.Equal("group-failed", error.Context);
        Assert.False(string.IsNullOrWhiteSpace(error.ExceptionType));
        Assert.False(string.IsNullOrWhiteSpace(error.ExceptionMessage));

        var statusFailure = Assert.IsType<DuckDbMetricFailure>(exporter.GetStatus().LastFailure);
        Assert.Equal(error.Operation, statusFailure.Operation);
        Assert.Equal(error.Context, statusFailure.Context);

        Assert.Contains(
            logFactory.Entries,
            entry => entry.Level == LogLevel.Error
                && string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal)
                && entry.Message.Contains("maintenance failed", StringComparison.Ordinal));
        Assert.Contains(
            listener.Events,
            e => string.Equals(e.Name, "MaintenanceFailed", StringComparison.Ordinal)
                && string.Equals(e.Payload["operation"] as string, "Compaction", StringComparison.Ordinal)
                && string.Equals(e.Payload["context"] as string, "group-failed", StringComparison.Ordinal));
    }

    [Fact]
    public void Backpressure_UpdatesStatusAndWritesLoggerWarning()
    {
        using var temp = new TempDirectory();
        var logFactory = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1,
            MaxStagedRows = 1,
            FlushByteThreshold = 0,
            EnableBackgroundMaintenance = false,
            LoggerFactory = logFactory,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("backpressure");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.backpressure");
        counter.Add(1, new KeyValuePair<string, object?>("route", "/a"));
        counter.Add(1, new KeyValuePair<string, object?>("route", "/b"));

        Assert.False(provider.ForceFlush());

        var status = exporter.GetStatus();
        Assert.Equal(0, status.StagedRows);
        var failure = Assert.IsType<DuckDbMetricFailure>(status.LastFailure);
        Assert.Equal("Export", failure.Operation);
        Assert.Equal("backpressure", failure.Context);

        var logEntry = Assert.Single(logFactory.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal("MetricsDuck", logEntry.Category);
        Assert.Contains("backpressure", logEntry.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void RunMaintenanceOnce_RunsRetentionReportsCancellationAndRejectsDisposedExporter()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            RetentionPeriod = TimeSpan.FromDays(1),
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var today = DateOnly.FromDateTime(DateTime.UtcNow);
        var expired = Path.Combine(
            temp.Path,
            TestDb.PointsDirectory,
            $"date={today.AddDays(-5):yyyy-MM-dd}");
        Directory.CreateDirectory(expired);
        File.WriteAllText(Path.Combine(expired, "part-old.parquet"), "dummy");

        var result = exporter.RunMaintenanceOnce();
        Assert.Equal(1, result.RemovedPartitions);
        Assert.False(result.Canceled);
        Assert.Null(result.Error);
        Assert.False(Directory.Exists(expired));

        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        var canceled = exporter.RunMaintenanceOnce(cancellation.Token);
        Assert.True(canceled.Canceled);
        Assert.Null(canceled.Error);

#pragma warning disable IDISP016 // Disposed rejection is inspected after explicit disposal.
#pragma warning disable IDISP017 // Explicit disposal is the behavior under test.
        exporter.Dispose();
#pragma warning restore IDISP017
        Assert.Throws<ObjectDisposedException>(() => exporter.RunMaintenanceOnce());
#pragma warning restore IDISP016
    }

    [Fact]
    public async Task RunMaintenanceOnce_ConcurrentCalls_AreSerialized()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            RetentionPeriod = TimeSpan.FromDays(1),
            EnableBackgroundMaintenance = true,
            CompactionInterval = TimeSpan.FromMinutes(15),
        };

        using var exporter = new DuckDbMetricExporter(options);
        var today = DateOnly.FromDateTime(DateTime.UtcNow);
        var expired = Path.Combine(
            temp.Path,
            TestDb.PointsDirectory,
            $"date={today.AddDays(-5):yyyy-MM-dd}");
        Directory.CreateDirectory(expired);
        File.WriteAllText(Path.Combine(expired, "part-old.parquet"), "dummy");

        var results = await Task.WhenAll(
            Enumerable.Range(0, 4).Select(_ => Task.Run(() => exporter.RunMaintenanceOnce())));

        Assert.All(results, result =>
        {
            Assert.False(result.Canceled);
            Assert.Null(result.Error);
        });
        Assert.Equal(1, results.Sum(result => result.RemovedPartitions));
        Assert.False(Directory.Exists(expired));
    }

    [Fact]
    public async Task ServiceCollectionAddDuckDbExporter_RegistersResolvableExporter()
    {
        using var temp = new TempDirectory();
        var meterName = TestProvider.NewMeterName("di");
        var services = new ServiceCollection();
        services.AddDuckDbExporter(options =>
        {
            options.DataDirectory = temp.Path;
            options.ExportIntervalMilliseconds = 3_600_000;
            options.ExportTimeoutMilliseconds = 30_000;
            options.FlushAge = TimeSpan.FromHours(1);
            options.FlushRowThreshold = 1_000_000;
            options.MaxStagedRows = 2_000_000;
            options.EnableBackgroundMaintenance = false;
        });
        services.AddOpenTelemetry().WithMetrics(metrics => metrics.AddMeter(meterName));

        using (var serviceProvider = services.BuildServiceProvider())
        {
            var exporter = serviceProvider.GetRequiredService<DuckDbMetricExporter>();
            var provider = serviceProvider.GetRequiredService<MeterProvider>();
            using var meter = new Meter(meterName);
            meter.CreateCounter<long>("test.di").Add(6);

            Assert.True(provider.ForceFlush());
            Assert.Equal(1, exporter.GetStatus().StagedRows);
            Assert.True(exporter.ForceFlush());
            Assert.Equal(0, exporter.GetStatus().StagedRows);

            await using var reader = TestDb.OpenInMemory();
            var rows = TestDb.Query(reader, $"SELECT metric_name, value_double FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}");
            var row = Assert.Single(rows);
            Assert.Equal("test.di", row[0]);
            Assert.Equal(6.0, row[1]);
        }
    }

    [Fact]
    public async Task ServiceCollectionLogging_WithoutOptionsLoggerFactory_LogsFlushFailureToHostPipeline()
    {
        using var temp = new TempDirectory();
        using var recording = new RecordingLoggerFactory();
        var meterName = TestProvider.NewMeterName("di-logging");
        var services = new ServiceCollection();
        services.AddLogging(builder =>
        {
            builder.SetMinimumLevel(LogLevel.Trace);
            builder.AddProvider(recording);
        });
        services.AddDuckDbExporter(options =>
        {
            options.DataDirectory = temp.Path;
            options.ExportIntervalMilliseconds = 3_600_000;
            options.ExportTimeoutMilliseconds = 30_000;
            options.FlushAge = TimeSpan.FromHours(1);
            options.FlushRowThreshold = 1_000_000;
            options.MaxStagedRows = 2_000_000;
            options.EnableBackgroundMaintenance = false;
        });
        services.AddOpenTelemetry().WithMetrics(metrics => metrics.AddMeter(meterName));

        using var provider = services.BuildServiceProvider();

        // ADR-0013: the hosted-service bridge fills the exporter logger proxy at host startup.
        foreach (var hostedService in provider.GetServices<IHostedService>())
        {
            await hostedService.StartAsync(CancellationToken.None);
        }

        // The one-time startup config echo (emitted at registration-time construction against
        // the then-unfilled proxy) is replayed exactly once on first fill.
        Assert.Contains(
            recording.Entries,
            entry => entry.Level == LogLevel.Information
                && string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal)
                && entry.Message.Contains("exporter starting", StringComparison.Ordinal));

        var exporter = provider.GetRequiredService<DuckDbMetricExporter>();
        var meterProvider = provider.GetRequiredService<MeterProvider>();
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.di_logging").Add(1);
        Assert.True(meterProvider.ForceFlush());
        Assert.Equal(1, exporter.GetStatus().StagedRows);

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");
        try
        {
            Assert.False(exporter.ForceFlush());
            Assert.Contains(
                recording.Entries,
                entry => entry.Level == LogLevel.Error
                    && string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal)
                    && entry.Message.Contains("flush failed", StringComparison.Ordinal));
        }
        finally
        {
            File.Delete(blocker);
        }
    }

    [Fact]
    public async Task ServiceCollectionLogging_ExplicitOptionsLoggerFactoryTakesPrecedenceOverHostPipeline()
    {
        using var temp = new TempDirectory();
        using var explicitRecording = new RecordingLoggerFactory();
        using var hostRecording = new RecordingLoggerFactory();
        var meterName = TestProvider.NewMeterName("di-logging-explicit");
        var services = new ServiceCollection();
        services.AddLogging(builder =>
        {
            builder.SetMinimumLevel(LogLevel.Trace);
            builder.AddProvider(hostRecording);
        });
        services.AddDuckDbExporter(options =>
        {
            options.DataDirectory = temp.Path;
            options.ExportIntervalMilliseconds = 3_600_000;
            options.ExportTimeoutMilliseconds = 30_000;
            options.FlushAge = TimeSpan.FromHours(1);
            options.FlushRowThreshold = 1_000_000;
            options.MaxStagedRows = 2_000_000;
            options.EnableBackgroundMaintenance = false;
            options.LoggerFactory = explicitRecording;
        });
        services.AddOpenTelemetry().WithMetrics(metrics => metrics.AddMeter(meterName));

        using var provider = services.BuildServiceProvider();
        foreach (var hostedService in provider.GetServices<IHostedService>())
        {
            await hostedService.StartAsync(CancellationToken.None);
        }

        var exporter = provider.GetRequiredService<DuckDbMetricExporter>();
        var meterProvider = provider.GetRequiredService<MeterProvider>();
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.di_logging_explicit").Add(1);
        Assert.True(meterProvider.ForceFlush());

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");
        try
        {
            Assert.False(exporter.ForceFlush());
            Assert.Contains(
                explicitRecording.Entries,
                entry => entry.Level == LogLevel.Error
                    && string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal)
                    && entry.Message.Contains("flush failed", StringComparison.Ordinal));
            Assert.DoesNotContain(
                hostRecording.Entries,
                entry => string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal));
        }
        finally
        {
            File.Delete(blocker);
        }
    }

    [Fact]
    public void ServiceCollectionLogging_MeterProviderOnlyResolution_FillsProxyAndLogsFlushFailure()
    {
        using var temp = new TempDirectory();
        using var recording = new RecordingLoggerFactory();
        var meterName = TestProvider.NewMeterName("di-logging-meterprovider-only");
        var services = new ServiceCollection();
        services.AddLogging(builder =>
        {
            builder.SetMinimumLevel(LogLevel.Trace);
            builder.AddProvider(recording);
        });
        services.AddDuckDbExporter(options =>
        {
            options.DataDirectory = temp.Path;
            options.ExportIntervalMilliseconds = 3_600_000;
            options.ExportTimeoutMilliseconds = 30_000;
            options.FlushAge = TimeSpan.Zero;
            options.FlushRowThreshold = 1_000_000;
            options.MaxStagedRows = 2_000_000;
            options.EnableBackgroundMaintenance = false;
        });
        services.AddOpenTelemetry().WithMetrics(metrics => metrics.AddMeter(meterName));

        using var provider = services.BuildServiceProvider();

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");
        try
        {
            // Only the MeterProvider is resolved: no host startup and no direct exporter
            // resolution. The deferred-builder configure callback fills the proxy during
            // MeterProvider construction (and replays the startup echo).
            var meterProvider = provider.GetRequiredService<MeterProvider>();
            Assert.Contains(
                recording.Entries,
                entry => entry.Level == LogLevel.Information
                    && string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal)
                    && entry.Message.Contains("exporter starting", StringComparison.Ordinal));

            using var meter = new Meter(meterName);
            meter.CreateCounter<long>("test.di_logging_meterprovider_only").Add(1);
            Assert.False(meterProvider.ForceFlush());

            Assert.Contains(
                recording.Entries,
                entry => entry.Level == LogLevel.Error
                    && string.Equals(entry.Category, "MetricsDuck", StringComparison.Ordinal)
                    && entry.Message.Contains("flush failed", StringComparison.Ordinal));
        }
        finally
        {
            File.Delete(blocker);
        }
    }

    private sealed class RecordingLoggerFactory : ILoggerFactory, ILoggerProvider
    {
        public ConcurrentQueue<(string Category, LogLevel Level, string Message, Exception? Exception)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName)
        {
            return new RecordingLogger(this, categoryName);
        }

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public void Dispose()
        {
        }

        private sealed class RecordingLogger : ILogger
        {
            private readonly RecordingLoggerFactory owner;
            private readonly string category;

            public RecordingLogger(RecordingLoggerFactory owner, string category)
            {
                this.owner = owner;
                this.category = category;
            }

            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull
            {
                return null;
            }

            public bool IsEnabled(LogLevel logLevel)
            {
                return true;
            }

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                this.owner.Entries.Enqueue((this.category, logLevel, formatter(state, exception), exception));
            }
        }
    }
}
