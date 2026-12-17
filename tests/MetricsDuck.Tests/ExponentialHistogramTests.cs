using System.Diagnostics.Metrics;
using MetricsDuck;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

public sealed class ExponentialHistogramTests
{
    [Fact]
    public async Task ExponentialHistogram_ExportsOptionalFieldsAndPreservesZeroBucket()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromDays(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("exponential");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter),
            builder => builder.AddView(
                "test.exp_hist",
                new Base2ExponentialBucketHistogramConfiguration { MaxSize = 160, MaxScale = 20 }));

        using var meter = new Meter(meterName);
        var histogram = meter.CreateHistogram<double>("test.exp_hist", unit: "ms");
        histogram.Record(0);
        histogram.Record(1);
        histogram.Record(1);
        histogram.Record(2.5);
        histogram.Record(8);

        Assert.True(provider.ForceFlush());
        Assert.True(exporter.ForceFlush());

        await using var reader = TestDb.OpenInMemory();
        var scan = TestDb.ParquetScan(temp.Path, TestDb.HistogramsDirectory);
        var row = TestDb.Query(
            reader,
            $"""
            SELECT metric_name,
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
                   neg_counts
            FROM {scan}
            """).Single();

        Assert.Equal("test.exp_hist", row[0]);
        Assert.Equal(5UL, row[1]);
        Assert.Equal(12.5, row[2]);
        Assert.Equal(0.0, row[3]);
        Assert.Equal(8.0, row[4]);
        Assert.Null(row[5]);
        Assert.Null(row[6]);
        Assert.NotNull(row[7]);
        Assert.Equal(1UL, row[8]);
        Assert.NotNull(row[9]);
        Assert.Null(row[11]);
        Assert.Null(row[12]);

        var positiveCounts = Assert.IsAssignableFrom<IEnumerable<ulong>>(row[10]).ToArray();
        Assert.NotEmpty(positiveCounts);
        Assert.Equal(5UL, 1UL + positiveCounts.Aggregate(0UL, (sum, value) => sum + value));
    }
}
