using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using MetricsDuck;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

namespace MetricsDuck.Tests;

public sealed class ScalarExportTests
{
    [Fact]
    public async Task CounterGaugeAndUpDownCounter_AreExportedWithSchemaAttributesAndResource()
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
        var meterName = TestProvider.NewMeterName("scalars");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter),
            builder => builder.ConfigureResource(resource => resource.AddAttributes(
                new Dictionary<string, object>(StringComparer.Ordinal)
                {
                    ["deployment.environment"] = "test",
                    ["host.cores"] = 8,
                })));

        using var meter = new Meter(meterName);
        var requests = meter.CreateCounter<long>("test.requests", unit: "requests");
        var payload = meter.CreateCounter<double>("test.payload", unit: "By");
        var queueDepth = meter.CreateGauge<long>("test.queue_depth", unit: "jobs");
        var temperature = meter.CreateGauge<double>("test.temperature", unit: "Cel");
        var inflight = meter.CreateUpDownCounter<long>("test.inflight", unit: "requests");

        var tags = new TagList
        {
            { "http.method", "GET" },
            { "http.status_code", 200 },
            { "cached", true },
            { "ratio", 1.5 },
        };

        requests.Add(3, tags);
        requests.Add(4, tags);
        payload.Add(12.5);
        queueDepth.Record(7);
        temperature.Record(21.25, new KeyValuePair<string, object?>("sensor", "rack-1"));
        inflight.Add(-2);

        Assert.True(provider.ForceFlush());
        Assert.True(exporter.ForceFlush());

        await using var reader = TestDb.OpenInMemory();
        var scan = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);

        var columns = TestDb.Describe(reader, $"SELECT * FROM {scan}");
        Assert.Equal(
            [
                ("ts_utc", "TIMESTAMP WITH TIME ZONE"),
                ("metric_name", "VARCHAR"),
                ("metric_unit", "VARCHAR"),
                ("instrument_kind", "VARCHAR"),
                ("temporality", "VARCHAR"),
                ("value_double", "DOUBLE"),
                ("attributes", "MAP(VARCHAR, VARCHAR)"),
                ("resource_attrs", "MAP(VARCHAR, VARCHAR)"),
                ("is_overflow", "BOOLEAN"),
                ("date", "DATE"),
            ],
            columns);

        var rows = TestDb.Query(
            reader,
            $"""
            SELECT metric_name,
                   metric_unit,
                   instrument_kind,
                   temporality,
                   value_double,
                   attributes['http.method'],
                   attributes['http.status_code'],
                   attributes['cached'],
                   attributes['ratio'],
                   attributes['sensor'],
                   resource_attrs['service.name'],
                   resource_attrs['service.instance.id'],
                   resource_attrs['deployment.environment'],
                   resource_attrs['host.cores'],
                   is_overflow,
                   date::VARCHAR
            FROM {scan}
            ORDER BY metric_name
            """);

        Assert.Equal(5, rows.Count);

        var expectedDate = DateOnly.FromDateTime(DateTime.UtcNow).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

        // test.inflight (non-monotonic sum)
        AssertRow(rows[0], ["test.inflight", "requests", "LongSumNonMonotonic", "Cumulative", -2.0, null, null, null, null, null, "metrics-duck-tests", "test-instance", "test", "8", false, expectedDate]);
        // test.payload
        AssertRow(rows[1], ["test.payload", "By", "DoubleSum", "Cumulative", 12.5, null, null, null, null, null, "metrics-duck-tests", "test-instance", "test", "8", false, expectedDate]);
        // test.queue_depth
        AssertRow(rows[2], ["test.queue_depth", "jobs", "LongGauge", "Cumulative", 7.0, null, null, null, null, null, "metrics-duck-tests", "test-instance", "test", "8", false, expectedDate]);
        // test.requests
        AssertRow(rows[3], ["test.requests", "requests", "LongSum", "Cumulative", 7.0, "GET", "200", "true", "1.5", null, "metrics-duck-tests", "test-instance", "test", "8", false, expectedDate]);
        // test.temperature
        AssertRow(rows[4], ["test.temperature", "Cel", "DoubleGauge", "Cumulative", 21.25, null, null, null, null, "rack-1", "metrics-duck-tests", "test-instance", "test", "8", false, expectedDate]);

        foreach (var row in rows)
        {
            Assert.Equal(expectedDate, row[15]);
            Assert.NotNull(row[0]);
        }
    }

    [Fact]
    public async Task Histogram_ExportsNPlusOneBucketsMinMaxAndSkipsZeroObservationPoints()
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
        var meterName = TestProvider.NewMeterName("histograms");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta),
            builder => builder
                .AddView("test.latency", new ExplicitBucketHistogramConfiguration
                {
                    Boundaries = [10, 25, 50, 100],
                    RecordMinMax = true,
                })
                .AddView("test.no_minmax", new ExplicitBucketHistogramConfiguration
                {
                    Boundaries = [1, 2],
                    RecordMinMax = false,
                }));

        using var meter = new Meter(meterName);
        var latency = meter.CreateHistogram<double>("test.latency", unit: "ms");
        var noMinMax = meter.CreateHistogram<double>("test.no_minmax", unit: "units");
        var empty = meter.CreateHistogram<double>("test.empty", unit: "units");

        var tags = new KeyValuePair<string, object?>("route", "/orders");
        foreach (var value in new[] { 5.0, 20.0, 30.0, 60.0, 200.0 })
        {
            latency.Record(value, tags);
        }

        noMinMax.Record(0.5);
        noMinMax.Record(1.5);
        noMinMax.Record(5.0);

        Assert.True(provider.ForceFlush());

        // A second collection with no new delta observations must not add zero-observation histogram rows.
        Assert.True(provider.ForceFlush());
        Assert.True(exporter.ForceFlush());

        await using var reader = TestDb.OpenInMemory();
        var scan = TestDb.ParquetScan(temp.Path, TestDb.HistogramsDirectory);

        var columns = TestDb.Describe(reader, $"SELECT * FROM {scan}");
        Assert.Equal(
            [
                ("ts_utc", "TIMESTAMP WITH TIME ZONE"),
                ("metric_name", "VARCHAR"),
                ("metric_unit", "VARCHAR"),
                ("temporality", "VARCHAR"),
                ("count", "UBIGINT"),
                ("sum_double", "DOUBLE"),
                ("min_double", "DOUBLE"),
                ("max_double", "DOUBLE"),
                ("explicit_bounds", "DOUBLE[]"),
                ("bucket_counts", "UBIGINT[]"),
                ("exp_scale", "INTEGER"),
                ("exp_zero_count", "UBIGINT"),
                ("pos_offset", "INTEGER"),
                ("pos_counts", "UBIGINT[]"),
                ("neg_offset", "INTEGER"),
                ("neg_counts", "UBIGINT[]"),
                ("attributes", "MAP(VARCHAR, VARCHAR)"),
                ("resource_attrs", "MAP(VARCHAR, VARCHAR)"),
                ("is_overflow", "BOOLEAN"),
                ("date", "DATE"),
            ],
            columns);

        var rows = TestDb.Query(
            reader,
            $"""
            SELECT metric_name,
                   metric_unit,
                   temporality,
                   count,
                   sum_double,
                   min_double,
                   max_double,
                   explicit_bounds,
                   bucket_counts,
                   attributes['route'],
                   exp_scale,
                   pos_offset,
                   neg_offset
            FROM {scan}
            ORDER BY metric_name
            """);

        // test.empty has no observations; there must be exactly one row per observed histogram.
        Assert.Equal(2, rows.Count);

        var latencyRow = rows.Single(r => Equals(r[0], "test.latency"));
        Assert.Equal("ms", latencyRow[1]);
        Assert.Equal("Delta", latencyRow[2]);
        Assert.Equal(5UL, latencyRow[3]);
        Assert.Equal(315.0, latencyRow[4]);
        Assert.Equal(5.0, latencyRow[5]);
        Assert.Equal(200.0, latencyRow[6]);
        Assert.Equal([10.0, 25.0, 50.0, 100.0], AsDoubles(latencyRow[7]));
        Assert.Equal([1UL, 1UL, 1UL, 1UL, 1UL], AsUlongs(latencyRow[8]));
        Assert.Equal("/orders", latencyRow[9]);
        Assert.Null(latencyRow[10]);
        Assert.Null(latencyRow[11]);
        Assert.Null(latencyRow[12]);

        var noMinMaxRow = rows.Single(r => Equals(r[0], "test.no_minmax"));
        Assert.Equal(3UL, noMinMaxRow[3]);
        Assert.Equal(7.0, noMinMaxRow[4]);
        Assert.Null(noMinMaxRow[5]);
        Assert.Null(noMinMaxRow[6]);
        Assert.Equal([1.0, 2.0], AsDoubles(noMinMaxRow[7]));
        Assert.Equal([1UL, 1UL, 1UL], AsUlongs(noMinMaxRow[8]));
        Assert.Null(noMinMaxRow[9]);
    }

    private static void AssertRow(object?[] actual, object?[] expected)
    {
        Assert.Equal(expected.Length, actual.Length);
        for (var i = 0; i < expected.Length; i++)
        {
            if (expected[i] is double expectedDouble)
            {
                Assert.Equal(expectedDouble, Convert.ToDouble(actual[i], System.Globalization.CultureInfo.InvariantCulture));
            }
            else
            {
                Assert.Equal(expected[i], actual[i]);
            }
        }
    }

    private static double[] AsDoubles(object? value)
    {
        return Assert.IsAssignableFrom<IEnumerable<double>>(value).ToArray();
    }

    private static ulong[] AsUlongs(object? value)
    {
        return Assert.IsAssignableFrom<IEnumerable<ulong>>(value).ToArray();
    }
}
