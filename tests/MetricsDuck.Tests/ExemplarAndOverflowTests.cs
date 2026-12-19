using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using MetricsDuck;
using OpenTelemetry;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

public sealed class ExemplarAndOverflowTests
{
    [Fact]
    public async Task Exemplars_WithAndWithoutActivity_AndCardinalityOverflow_AreExported()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromDays(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            IncludeExemplars = true,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("exemplars");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter),
            builder => builder
                .SetExemplarFilter(ExemplarFilterType.AlwaysOn)
                .AddView("test.overflow", new MetricStreamConfiguration { CardinalityLimit = 1 }));

        using var meter = new Meter(meterName);
        var requests = meter.CreateCounter<long>("test.requests");
        var noTrace = meter.CreateCounter<long>("test.no_trace");
        var overflow = meter.CreateCounter<long>("test.overflow");

        using var listener = new ActivityListener
        {
            ShouldListenTo = source => string.Equals(source.Name, "MetricsDuck.Tests.Exemplars", StringComparison.Ordinal),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        using var activitySource = new ActivitySource("MetricsDuck.Tests.Exemplars");

        Activity? activity;
        using (activity = activitySource.StartActivity("test-span"))
        {
            Assert.NotNull(activity);
            requests.Add(5, new KeyValuePair<string, object?>("route", "/orders"));
        }

        noTrace.Add(2);
        overflow.Add(1, new KeyValuePair<string, object?>("customer", "a"));
        overflow.Add(3, new KeyValuePair<string, object?>("customer", "b"));

        Assert.True(provider.ForceFlush());
        Assert.True(exporter.ForceFlush());

        await using var reader = TestDb.OpenInMemory();

        var exemplarScan = TestDb.ParquetScan(temp.Path, TestDb.ExemplarsDirectory);
        var exemplarColumns = TestDb.Describe(reader, $"SELECT * FROM {exemplarScan}");
        Assert.Equal(
            [
                ("ts_utc", "TIMESTAMP WITH TIME ZONE"),
                ("metric_name", "VARCHAR"),
                ("value_double", "DOUBLE"),
                ("trace_id", "VARCHAR"),
                ("span_id", "VARCHAR"),
                ("filtered_attributes", "MAP(VARCHAR, VARCHAR)"),
                ("date", "DATE"),
            ],
            exemplarColumns);

        var exemplarRows = TestDb.Query(
            reader,
            $"""
            SELECT metric_name,
                   value_double,
                   trace_id,
                   span_id,
                   len(map_keys(filtered_attributes)),
                   date::VARCHAR
            FROM {exemplarScan}
            WHERE metric_name IN ('test.requests', 'test.no_trace')
            ORDER BY metric_name
            """);

        Assert.Equal(2, exemplarRows.Count);

        var requestsExemplar = exemplarRows.Single(r => Equals(r[0], "test.requests"));
        Assert.Equal(5.0, requestsExemplar[1]);
        Assert.Equal(activity!.TraceId.ToHexString(), requestsExemplar[2]);
        Assert.Equal(activity.SpanId.ToHexString(), requestsExemplar[3]);
        Assert.Equal(0, Convert.ToInt32(requestsExemplar[4], System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(DateOnly.FromDateTime(DateTime.UtcNow).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), requestsExemplar[5]);

        var noTraceExemplar = exemplarRows.Single(r => Equals(r[0], "test.no_trace"));
        Assert.Equal(2.0, noTraceExemplar[1]);
        Assert.Null(noTraceExemplar[2]);
        Assert.Null(noTraceExemplar[3]);
        Assert.Equal(0, Convert.ToInt32(noTraceExemplar[4], System.Globalization.CultureInfo.InvariantCulture));

        var pointScan = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);
        var overflowRows = TestDb.Query(
            reader,
            $"""
            SELECT attributes['customer'],
                   attributes['otel.metric.overflow'],
                   is_overflow,
                   value_double
            FROM {pointScan}
            WHERE metric_name = 'test.overflow'
            ORDER BY value_double
            """);

        Assert.Equal(2, overflowRows.Count);
        Assert.Equal(["a", null], overflowRows.Select(r => r[0]).ToArray());
        Assert.Equal([null, "true"], overflowRows.Select(r => r[1]).ToArray());
        Assert.Equal([false, true], overflowRows.Select(r => (bool)r[2]!).ToArray());
        Assert.Equal([1.0, 3.0], overflowRows.Select(r => (double)r[3]!).ToArray());

        // Preserve otel.metric.overflow in the MAP as well as surfacing the typed is_overflow column.
        Assert.Equal(1L, TestDb.ScalarLong(
            reader,
            $"""
            SELECT COUNT(*)
            FROM {pointScan}
            WHERE metric_name = 'test.overflow'
              AND attributes['otel.metric.overflow'] = 'true'
              AND is_overflow = TRUE
            """));
    }

    [Fact]
    public async Task HistogramCardinalityOverflow_SetsIsOverflowAndPreservesRawTag()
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
        var meterName = TestProvider.NewMeterName("histogram-overflow");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter),
            builder => builder.AddView("test.overflow_hist", new MetricStreamConfiguration { CardinalityLimit = 1 }));
        using var meter = new Meter(meterName);
        var histogram = meter.CreateHistogram<double>("test.overflow_hist");
        histogram.Record(1, new KeyValuePair<string, object?>("customer", "a"));
        histogram.Record(3, new KeyValuePair<string, object?>("customer", "b"));

        Assert.True(provider.ForceFlush());
        Assert.True(exporter.ForceFlush());

        await using var reader = TestDb.OpenInMemory();
        var scan = TestDb.ParquetScan(temp.Path, TestDb.HistogramsDirectory);
        var rows = TestDb.Query(
            reader,
            $"""
            SELECT attributes['customer'],
                   attributes['otel.metric.overflow'],
                   is_overflow,
                   count,
                   sum_double
            FROM {scan}
            WHERE metric_name = 'test.overflow_hist'
            ORDER BY sum_double
            """);

        Assert.Equal(2, rows.Count);
        Assert.Equal(["a", null], rows.Select(r => r[0]).ToArray());
        Assert.Equal([null, "true"], rows.Select(r => r[1]).ToArray());
        Assert.Equal([false, true], rows.Select(r => (bool)r[2]!).ToArray());
        Assert.Equal([1UL, 1UL], rows.Select(r => (ulong)r[3]!).ToArray());
        Assert.Equal([1.0, 3.0], rows.Select(r => (double)r[4]!).ToArray());
    }

    [Fact]
    public async Task IncludeExemplarsFalse_OmitsExemplarsTable()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromDays(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            IncludeExemplars = false,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("no-exemplars");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter),
            builder => builder.SetExemplarFilter(ExemplarFilterType.AlwaysOn));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.no_exemplars").Add(1);

        Assert.True(provider.ForceFlush());
        Assert.True(exporter.ForceFlush());

        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.ExemplarsDirectory));
        Assert.False(Directory.Exists(Path.Combine(temp.Path, TestDb.ExemplarsDirectory)));
    }
}
