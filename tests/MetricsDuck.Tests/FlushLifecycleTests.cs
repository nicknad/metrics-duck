using System.Diagnostics.Metrics;
using System.Text.RegularExpressions;
using MetricsDuck;
using OpenTelemetry;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

public sealed class FlushLifecycleTests
{
    [Fact]
    public void InvalidTimeout_ThrowsPerBaseExporterContract()
    {
        // OpenTelemetry's BaseExporter validates the timeout before OnForceFlush /
        // OnShutdown ever run, so values below Timeout.Infinite never reach the
        // exporter's Deadline handling; ArgumentOutOfRangeException is the contract.
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            EnableBackgroundMaintenance = false,
        };

        using (var exporter = new DuckDbMetricExporter(options))
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => exporter.ForceFlush(-2));
        }

        using (var exporter = new DuckDbMetricExporter(options))
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => exporter.Shutdown(-2));
        }
    }

    [Fact]
    public async Task VolumeThreshold_FlushesWithoutForceFlush_HourPartitionIsReadableFromAnotherConnection()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 2,
            MaxStagedRows = 100,
            PartitionByHour = true,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("volume");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.volume");

        counter.Add(1, new KeyValuePair<string, object?>("bucket", "a"));
        counter.Add(2, new KeyValuePair<string, object?>("bucket", "b"));

        // Exactly two metric points are exported, hitting FlushRowThreshold. No exporter.ForceFlush is called.
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var file = Directory.EnumerateFiles(
            Path.Combine(temp.Path, TestDb.PointsDirectory),
            "*.parquet",
            SearchOption.AllDirectories).Single();
        var relativePath = Path.GetRelativePath(Path.Combine(temp.Path, TestDb.PointsDirectory), file).Replace('\\', '/');
        Assert.Matches(new Regex(@"^date=\d{4}-\d{2}-\d{2}/hour=(?:[0-9]|1[0-9]|2[0-3])/part-.+\.parquet$", RegexOptions.NonBacktracking), relativePath);

        // A separate, file-backed connection reads the Parquet dataset while the exporter is still alive.
        var visualizerDb = Path.Combine(temp.Path, "visualizer.duckdb");
        await using var visualizer = TestDb.OpenFile(visualizerDb);
        var scan = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);
        var columns = TestDb.Describe(visualizer, $"SELECT * FROM {scan}");
        Assert.Contains(("date", "DATE"), columns);
        Assert.Contains(("hour", "BIGINT"), columns);

        var row = TestDb.Query(
            visualizer,
            $"""
            SELECT COUNT(*),
                   SUM(value_double),
                   COUNT(DISTINCT date),
                   COUNT(DISTINCT hour),
                   MIN(hour),
                   CAST(SUM(CASE WHEN date IS NOT NULL AND hour IS NOT NULL THEN 1 ELSE 0 END) AS BIGINT)
            FROM {scan}
            """).Single();

        Assert.Equal(2L, row[0]);
        Assert.Equal(3.0, row[1]);
        Assert.Equal(1L, row[2]);
        Assert.Equal(1L, row[3]);
        Assert.NotNull(row[4]);
        Assert.Equal(2L, row[5]);

        // A second read after more data is published still works without reconnecting.
        var pressure = meter.CreateCounter<double>("test.volume_pressure");
        pressure.Add(1.5, new KeyValuePair<string, object?>("bucket", "c"));
        pressure.Add(2.5, new KeyValuePair<string, object?>("bucket", "d"));
        Assert.True(provider.ForceFlush());

        var count = TestDb.ScalarLong(
            visualizer,
            $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)} WHERE metric_name = 'test.volume_pressure'");
        Assert.Equal(2L, count);
    }

    [Fact]
    public async Task AgeThreshold_FlushesOnNextExportAfterAgeElapsed()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromMilliseconds(150),
            FlushRowThreshold = 1_000,
            MaxStagedRows = 2_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("age");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.age");

        counter.Add(1);
        Assert.True(provider.ForceFlush());
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await Task.Delay(250);

        counter.Add(1);
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await using var reader = TestDb.OpenInMemory();
        var rows = TestDb.Query(
            reader,
            $"SELECT value_double FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)} ORDER BY value_double");
        Assert.Equal([1.0, 2.0], rows.Select(r => (double)r[0]!).ToArray());
    }

    [Fact]
    public async Task AgeThreshold_EmptyPeriodicExportStillFlushesStagedRows()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromMilliseconds(150),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("empty-age");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta));
        using var meter = new Meter(meterName);
        var histogram = meter.CreateHistogram<double>("test.empty_age", unit: "ms");
        histogram.Record(12.5);

        Assert.True(provider.ForceFlush());
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.HistogramsDirectory));

        await Task.Delay(250);

        // No new observations arrive. The periodic reader still calls Export with an empty/zero-count
        // materialized batch, which must honor the age trigger for the row staged above.
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.HistogramsDirectory));

        await using var reader = TestDb.OpenInMemory();
        var row = TestDb.Query(
            reader,
            $"SELECT COUNT(*), SUM(sum_double) FROM {TestDb.ParquetScan(temp.Path, TestDb.HistogramsDirectory)}").Single();
        Assert.Equal(1L, row[0]);
        Assert.Equal(12.5, row[1]);
    }

    [Fact]
    public async Task ByteThreshold_TriggersFlushBeforeAgeOrRowThreshold()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 10_000,
            FlushByteThreshold = 1,
            MaxStagedRows = 20_000,
            MaxStagedBytes = 1024 * 1024,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("bytes");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.bytes").Add(1);

        Assert.True(provider.ForceFlush());
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
    }

    [Fact]
    public async Task ForceFlushFailure_IsReportedWithoutThrowing_AndSucceedsAfterIoRecovers()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.Zero,
            FlushRowThreshold = 1_000,
            MaxStagedRows = 2_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("io-failure");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.io_failure");
        counter.Add(1);

        // A regular file where the points partition directory must be created forces an I/O failure.
        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");

        Assert.False(provider.ForceFlush());
        Assert.False(exporter.ForceFlush());
        Assert.False(Directory.Exists(blocker));

        File.Delete(blocker);

        // The staged row survived the failed flush attempt and is published on the next ForceFlush.
        Assert.True(exporter.ForceFlush());
        await using var reader = TestDb.OpenInMemory();
        var count = TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}");
        Assert.Equal(1L, count);
    }

    [Fact]
    public async Task ExporterDispose_FlushesPendingStagedRows()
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
        var meterName = TestProvider.NewMeterName("dispose");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.dispose").Add(9);

        Assert.True(provider.ForceFlush());
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

#pragma warning disable IDISP017 // Explicit mid-test disposal verifies Dispose flushes staged rows before the using scope ends.
        exporter.Dispose();
#pragma warning restore IDISP017

        await using var reader = TestDb.OpenInMemory();
        var rows = TestDb.Query(reader, $"SELECT value_double FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}");
        var row = Assert.Single(rows);
        Assert.Equal(9.0, row[0]);
    }

    [Fact]
    public async Task AddDuckDbExporter_ShutdownFlushesStagedRows()
    {
        using var temp = new TempDirectory();
        var meterName = TestProvider.NewMeterName("extension");

        using (var provider = Sdk.CreateMeterProviderBuilder()
            .AddMeter(meterName)
            .AddDuckDbExporter(options =>
            {
                options.DataDirectory = temp.Path;
                options.ExportIntervalMilliseconds = 3_600_000;
                options.ExportTimeoutMilliseconds = 30_000;
                options.FlushAge = TimeSpan.FromHours(1);
                options.FlushRowThreshold = 1_000_000;
                options.MaxStagedRows = 2_000_000;
                options.EnableBackgroundMaintenance = false;
            })
            .Build())
        {
            using var meter = new Meter(meterName);
            meter.CreateCounter<long>("test.extension").Add(4);
        }

        // Disposing the provider collected the counter, exported it, and shut down the exporter (which flushed).
        await using var reader = TestDb.OpenInMemory();
        var rows = TestDb.Query(reader, $"SELECT metric_name, value_double FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}");
        var row = Assert.Single(rows);
        Assert.Equal("test.extension", row[0]);
        Assert.Equal(4.0, row[1]);
    }
}
