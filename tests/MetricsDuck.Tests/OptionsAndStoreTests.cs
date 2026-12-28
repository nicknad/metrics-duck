using MetricsDuck;
using MetricsDuck.Internal;

namespace MetricsDuck.Tests;

public sealed class OptionsAndStoreTests
{
    [Fact]
    public void Options_ExposeDocumentedDefaults()
    {
        var options = new DuckDbMetricExporterOptions();

        Assert.Equal(string.Empty, options.DataDirectory);
        Assert.Equal(10_000, options.ExportIntervalMilliseconds);
        Assert.Equal(10_000, options.ExportTimeoutMilliseconds);
        Assert.Equal(TimeSpan.FromSeconds(30), options.FlushAge);
        Assert.Equal(100_000, options.FlushRowThreshold);
        Assert.Equal(64L * 1024 * 1024, options.FlushByteThreshold);
        Assert.Equal(500_000, options.MaxStagedRows);
        Assert.Equal(256L * 1024 * 1024, options.MaxStagedBytes);
        Assert.False(options.PartitionByHour);
        Assert.True(options.IncludeExemplars);
        Assert.Equal(TimeSpan.FromMinutes(15), options.CompactionInterval);
        Assert.Equal(TimeSpan.FromMinutes(10), options.CompactionMinAge);
        Assert.Equal(128L * 1024 * 1024, options.CompactionTargetFileBytes);
        Assert.Equal(TimeSpan.FromDays(14), options.RetentionPeriod);
        Assert.True(options.EnableBackgroundMaintenance);
    }

    [Fact]
    public void Exporter_RejectsMissingOrInconsistentOptions()
    {
#pragma warning disable IDISP004 // These constructor calls are expected to throw before returning a disposable instance.
        Assert.Throws<ArgumentException>(() =>
        {
            _ = new DuckDbMetricExporter(new DuckDbMetricExporterOptions());
        });

        var badRows = new DuckDbMetricExporterOptions
        {
            DataDirectory = Path.GetTempPath(),
            FlushRowThreshold = 10,
            MaxStagedRows = 9,
        };
        Assert.Throws<ArgumentOutOfRangeException>(() =>
        {
            _ = new DuckDbMetricExporter(badRows);
        });

        var badBytes = new DuckDbMetricExporterOptions
        {
            DataDirectory = Path.GetTempPath(),
            FlushByteThreshold = 2_000,
            MaxStagedBytes = 1_000,
        };
        Assert.Throws<ArgumentOutOfRangeException>(() =>
        {
            _ = new DuckDbMetricExporter(badBytes);
        });
#pragma warning restore IDISP004
    }

    [Fact]
    public void Exporter_RejectsGlobCharactersInDataDirectory()
    {
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = Path.Combine(Path.GetTempPath(), "metrics[2026]"),
        };

#pragma warning disable IDISP004 // Constructor is expected to throw before returning a disposable instance.
        var ex = Assert.Throws<ArgumentException>(() =>
        {
            _ = new DuckDbMetricExporter(options);
        });
#pragma warning restore IDISP004

        Assert.Equal("DataDirectory", ex.ParamName);
    }

    [Fact]
    public void Exporter_RejectsCompactionIntervalBeyondTimerCapacity()
    {
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = Path.GetTempPath(),
            CompactionInterval = TimeSpan.FromDays(60),
        };

#pragma warning disable IDISP004 // Constructor is expected to throw before returning a disposable instance.
        Assert.Throws<ArgumentOutOfRangeException>(() =>
        {
            _ = new DuckDbMetricExporter(options);
        });
#pragma warning restore IDISP004
    }

    [Fact]
    public void Store_RowBudgetFlushesExistingRowsBeforeBackpressure_AndRejectsOversizedBatch()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 100,
            FlushByteThreshold = 0,
            MaxStagedRows = 100,
            MaxStagedBytes = 10 * 1024 * 1024,
            EnableBackgroundMaintenance = false,
        };

        var now = DateTimeOffset.UtcNow;
        using var store = new DuckDbMetricStore(options);

        // A single batch larger than the hard cap cannot be staged or flushed.
        var oversized = CreateBatch(101, now);
        Assert.Equal(StageStatus.Backpressure, store.StageAndMaybeFlush(oversized, now));
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // 60 rows stay staged below the 100-row flush threshold.
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(60, now), now));
        Assert.Equal(60, store.StagedRowCount);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // Another 60 rows would exceed the cap, so the store first flushes the 60 existing rows and
        // then appends the incoming batch.
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(60, now), now));
        Assert.Equal(60, store.StagedRowCount);
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        store.Flush();
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(2, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
    }

    [Fact]
    public void Store_ByteBudgetRejectsBatchThatWouldExceedMaxStagedBytes()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 1_000,
            MaxStagedBytes = 500,
            EnableBackgroundMaintenance = false,
        };

        var now = DateTimeOffset.UtcNow;
        using var store = new DuckDbMetricStore(options);

        // Each synthetic record is estimated at 156 bytes; four records exceed 500 bytes, three fit.
        Assert.Equal(StageStatus.Backpressure, store.StageAndMaybeFlush(CreateBatch(4, now), now));
        Assert.Equal(0, store.StagedRowCount);

        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(3, now), now));
        Assert.Equal(3, store.StagedRowCount);
        Assert.InRange(store.StagedBytes, 1, 500);
    }

    [Fact]
    public void Store_EmptyBatchStillHonorsAgeFlushTrigger()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromSeconds(30),
            FlushRowThreshold = 1_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 2_000,
            EnableBackgroundMaintenance = false,
        };

        var stagedAt = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        using var store = new DuckDbMetricStore(options);

        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(1, stagedAt), stagedAt));
        Assert.Equal(1, store.StagedRowCount);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // A later export with no materialized rows (for example, only zero-observation histograms)
        // must still flush rows whose age has reached FlushAge.
        Assert.Equal(
            StageStatus.Success,
            store.StageAndMaybeFlush(new MetricBatch(), stagedAt.AddSeconds(31)));
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
    }

    [Fact]
    public void Store_ArrowMapStaging_StagesAllTablesAndFlushes()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            FlushByteThreshold = 0,
            EnableBackgroundMaintenance = false,
            UseArrowMapStaging = true,
        };

        var now = DateTimeOffset.UtcNow;
        using var store = new DuckDbMetricStore(options);
        var batch = CreateBatch(3, now);
        batch.Add(new HistogramRecord(
            now,
            "h",
            MetricUnit: null,
            "Cumulative",
            Count: 2,
            Sum: 3.0,
            Min: 1.0,
            Max: 2.0,
            ExplicitBounds: [1.0, 2.0],
            BucketCounts: [1UL, 1UL, 0UL],
            ExpScale: null,
            ExpZeroCount: null,
            PosOffset: null,
            PosCounts: null,
            NegOffset: null,
            NegCounts: null,
            AttributeKeys: ["k"],
            AttributeValues: ["v"],
            ResourceKeys: [],
            ResourceValues: [],
            IsOverflow: false));
        batch.Add(new ExemplarRecord(
            now,
            "m",
            Value: 1.0,
            TraceId: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            SpanId: "bbbbbbbbbbbbbbbb",
            FilteredKeys: ["dropped"],
            FilteredValues: ["x"]));

        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(batch, now));
        Assert.Equal(5, store.StagedRowCount);

        store.Flush();

        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.HistogramsDirectory));
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.ExemplarsDirectory));

        using var reader = TestDb.OpenInMemory();
        Assert.Equal(3L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.HistogramsDirectory)}"));
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.ExemplarsDirectory)}"));
    }

    private static MetricBatch CreateBatch(int rows, DateTimeOffset timestamp)
    {
        var batch = new MetricBatch();
        for (var i = 0; i < rows; i++)
        {
            batch.Add(new MetricPointRecord(
                timestamp,
                "m",
                MetricUnit: null,
                "LongSum",
                "Cumulative",
                1.0,
                Array.Empty<string>(),
                Array.Empty<string>(),
                Array.Empty<string>(),
                Array.Empty<string>(),
                IsOverflow: false));
        }

        return batch;
    }
}
