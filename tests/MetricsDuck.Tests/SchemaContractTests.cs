using System.Text.Json;
using MetricsDuck;
using MetricsDuck.Internal;

namespace MetricsDuck.Tests;

public sealed class SchemaContractTests
{
    [Fact]
    public async Task Exporter_WritesSchemaMarker_AndHourPartitionsUseConsistentBigintLayout()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            PartitionByHour = true,
            EnableBackgroundMaintenance = false,
        };

        using (var store = new DuckDbMetricStore(options))
        {
            var timestamp8 = new DateTimeOffset(2026, 12, 18, 8, 20, 0, TimeSpan.Zero);
            var timestamp16 = new DateTimeOffset(2026, 12, 18, 16, 20, 0, TimeSpan.Zero);
            var batch = new MetricBatch();
            batch.Add(CreatePoint(timestamp8, "hour.eight"));
            batch.Add(CreatePoint(timestamp16, "hour.sixteen"));
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(batch, timestamp8));
            store.Flush();
        }

        var markerPath = Path.Combine(temp.Path, MetricsDuckSchema.SchemaFileName);
        Assert.True(File.Exists(markerPath));
        using (var document = JsonDocument.Parse(File.ReadAllText(markerPath)))
        {
            Assert.Equal(
                MetricsDuckSchema.SchemaVersion,
                document.RootElement.GetProperty("schema_version").GetInt32());
        }

        var files = Directory.EnumerateFiles(
            Path.Combine(temp.Path, TestDb.PointsDirectory),
            "*.parquet",
            SearchOption.AllDirectories).ToArray();
        Assert.Equal(2, files.Length);
        var relativeDirectories = files
            .Select(file => Path.GetRelativePath(Path.Combine(temp.Path, TestDb.PointsDirectory), Path.GetDirectoryName(file)!))
            .Select(path => path.Replace('\\', '/'))
            .OrderBy(path => path, StringComparer.Ordinal)
            .ToArray();
        Assert.Equal(["date=2026-12-18/hour=16", "date=2026-12-18/hour=8"], relativeDirectories);

        await using var reader = TestDb.OpenInMemory();
        var scan = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);
        var columns = TestDb.Describe(reader, $"SELECT * FROM {scan}");
        Assert.Contains(("date", "DATE"), columns);
        Assert.Contains(("hour", "BIGINT"), columns);

        var hours = TestDb.Query(
            reader,
            $"""
            SELECT metric_name, hour
            FROM {scan}
            ORDER BY hour
            """);
        Assert.Equal(2, hours.Count);
        Assert.Equal("hour.eight", hours[0][0]);
        Assert.Equal(8L, TestDb.ToInt64(hours[0][1]));
        Assert.Equal("hour.sixteen", hours[1][0]);
        Assert.Equal(16L, TestDb.ToInt64(hours[1][1]));
    }

    [Fact]
    public void Exporter_RejectsUnmarkedNonEmptyDataset()
    {
        using var temp = new TempDirectory();
        var partition = Path.Combine(temp.Path, MetricsDuckSchema.Tables.MetricPoints, "date=2026-12-18", "hour=8");
        Directory.CreateDirectory(partition);
        File.WriteAllText(Path.Combine(partition, "part-old.parquet"), "dummy");

        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            EnableBackgroundMaintenance = false,
        };

        var failure = Assert.Throws<InvalidDataException>(() =>
        {
#pragma warning disable IDISP004 // Construction is expected to throw before returning a disposable instance.
            _ = new DuckDbMetricExporter(options);
#pragma warning restore IDISP004
        });
        Assert.Contains("Unmarked legacy datasets", failure.Message, StringComparison.Ordinal);
        Assert.False(File.Exists(Path.Combine(temp.Path, MetricsDuckSchema.SchemaFileName)));

        TestDb.WriteSchemaMarker(temp.Path);
        using var exporter = new DuckDbMetricExporter(options);
        Assert.True(File.Exists(Path.Combine(temp.Path, MetricsDuckSchema.SchemaFileName)));
    }

    [Fact]
    public void Exporter_RejectsUnsupportedOrInvalidSchemaMarker()
    {
        using var temp = new TempDirectory();
        var markerPath = Path.Combine(temp.Path, MetricsDuckSchema.SchemaFileName);
        File.WriteAllText(markerPath, """{"schema_version": 999}""");

        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            EnableBackgroundMaintenance = false,
        };
#pragma warning disable IDISP004 // These constructor calls are expected to throw before returning a disposable instance.
        var unsupported = Assert.Throws<NotSupportedException>(() =>
        {
            _ = new DuckDbMetricExporter(options);
        });
#pragma warning restore IDISP004
        Assert.Contains("999", unsupported.Message, StringComparison.Ordinal);

        File.WriteAllText(markerPath, "not json");
#pragma warning disable IDISP004 // This constructor call is expected to throw before returning a disposable instance.
        var invalid = Assert.Throws<InvalidDataException>(() =>
        {
            _ = new DuckDbMetricExporter(options);
        });
#pragma warning restore IDISP004
        Assert.Contains("not valid JSON", invalid.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void SchemaConstants_MatchPublishedTableAndColumnNames()
    {
        Assert.Equal(1, MetricsDuckSchema.SchemaVersion);
        Assert.Equal(".metricsduck.schema.json", MetricsDuckSchema.SchemaFileName);
        Assert.Equal(".metricsduck.writer.lock", MetricsDuckSchema.WriterLockFileName);
        Assert.Equal("otel_metric_points", MetricsDuckSchema.Tables.MetricPoints);
        Assert.Equal("otel_histograms", MetricsDuckSchema.Tables.Histograms);
        Assert.Equal("otel_exemplars", MetricsDuckSchema.Tables.Exemplars);
        Assert.Equal("ts_utc", MetricsDuckSchema.Columns.TsUtc);
        Assert.Equal("is_overflow", MetricsDuckSchema.Columns.IsOverflow);
        Assert.Equal("hour", MetricsDuckSchema.Columns.Hour);
        Assert.Equal("date", MetricsDuckSchema.Columns.Date);
    }

    private static MetricPointRecord CreatePoint(DateTimeOffset timestamp, string metricName)
    {
        return new MetricPointRecord(
            timestamp,
            metricName,
            MetricUnit: null,
            "LongSum",
            "Cumulative",
            1.0,
            Array.Empty<string>(),
            Array.Empty<string>(),
            Array.Empty<string>(),
            Array.Empty<string>(),
            IsOverflow: false);
    }
}
