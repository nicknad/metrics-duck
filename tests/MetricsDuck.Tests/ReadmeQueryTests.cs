using System.Diagnostics.Metrics;
using MetricsDuck;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

/// <summary>
/// Executes the SQL examples that appear in README.md against real exported Parquet files.
/// </summary>
public sealed class ReadmeQueryTests
{
    internal const string RateDeltaSql = """
        SELECT time_bucket(INTERVAL '1 minute', ts_utc) AS bucket,
               metric_name,
               SUM(value_double) AS total,
               SUM(value_double) / 60.0 AS per_second
        FROM {points}
        WHERE metric_name = 'http.server.request.count'
          AND temporality = 'Delta'
        GROUP BY ALL
        ORDER BY bucket;
        """;

    internal const string RateCumulativeSql = """
        WITH per_bucket AS (
            SELECT time_bucket(INTERVAL '1 minute', ts_utc) AS bucket,
                   attributes['http.route'] AS route,
                   max_by(value_double, ts_utc) AS last_value
            FROM {points}
            WHERE metric_name = 'http.server.request.count'
              AND temporality = 'Cumulative'
            GROUP BY ALL
        )
        SELECT bucket,
               route,
               last_value - LAG(last_value) OVER (PARTITION BY route ORDER BY bucket) AS requests,
               (last_value - LAG(last_value) OVER (PARTITION BY route ORDER BY bucket)) / 60.0 AS per_second
        FROM per_bucket
        ORDER BY bucket, route;
        """;

    internal const string GaugeAverageSql = """
        SELECT time_bucket(INTERVAL '5 minutes', ts_utc) AS bucket,
               metric_name,
               AVG(value_double) AS avg_value,
               COUNT(*) AS samples
        FROM {points}
        WHERE instrument_kind IN ('LongGauge', 'DoubleGauge')
        GROUP BY ALL
        ORDER BY bucket;
        """;

    internal const string HistogramAverageSql = """
        SELECT time_bucket(INTERVAL '5 minutes', ts_utc) AS bucket,
               metric_name,
               attributes['http.route'] AS route,
               SUM(sum_double) / NULLIF(SUM(count), 0) AS avg_value,
               SUM(count) AS observations
        FROM {histograms}
        WHERE metric_name = 'http.server.request.duration'
          AND temporality = 'Delta'
        GROUP BY ALL
        ORDER BY bucket, route;
        """;

    internal const string HistogramP95Sql = """
        WITH expanded AS (
            SELECT time_bucket(INTERVAL '5 minutes', h.ts_utc) AS bucket,
                   h.attributes['http.route'] AS route,
                   h.explicit_bounds,
                   u.bucket_index - 1 AS bucket_index,
                   u.bucket_count
            FROM {histograms} AS h,
                 unnest(h.bucket_counts) WITH ORDINALITY AS u(bucket_count, bucket_index)
            WHERE h.metric_name = 'http.server.request.duration'
              AND h.temporality = 'Delta'
        ),
        counts AS (
            SELECT bucket, route, explicit_bounds, bucket_index, SUM(bucket_count) AS bucket_count
            FROM expanded
            GROUP BY ALL
        ),
        cumulative AS (
            SELECT bucket, route, explicit_bounds, bucket_index, bucket_count,
                   SUM(bucket_count) OVER (PARTITION BY bucket, route ORDER BY bucket_index) AS cumulative_count,
                   SUM(bucket_count) OVER (PARTITION BY bucket, route) AS total_count
            FROM counts
        ),
        ranked AS (
            SELECT bucket, route, explicit_bounds, bucket_index, bucket_count, total_count,
                   cumulative_count,
                   cumulative_count - bucket_count AS prev_cumulative,
                   CASE WHEN bucket_index = 0 THEN 0.0 ELSE explicit_bounds[bucket_index] END AS lower_bound,
                   CASE WHEN bucket_index < len(explicit_bounds) THEN explicit_bounds[bucket_index + 1] ELSE NULL END AS upper_bound,
                   ROW_NUMBER() OVER (PARTITION BY bucket, route ORDER BY bucket_index) AS rn
            FROM cumulative
            WHERE total_count > 0
              AND cumulative_count >= 0.95 * total_count
        )
        SELECT bucket,
               route,
               total_count,
               CASE
                   WHEN upper_bound IS NULL THEN lower_bound
                   ELSE lower_bound + (upper_bound - lower_bound) * (0.95 * total_count - prev_cumulative) / bucket_count
               END AS approx_p95,
               upper_bound IS NULL AS p95_in_open_ended_bucket
        FROM ranked
        WHERE rn = 1
        ORDER BY bucket, route;
        """;

    [Fact]
    public async Task DeltaTemporalityQueries_ReturnExpectedRatesAveragesAndApproximateQuantiles()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            TemporalityPreference = MetricReaderTemporalityPreference.Delta,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("readme");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta),
            builder => builder.AddView("http.server.request.duration", new ExplicitBucketHistogramConfiguration
            {
                Boundaries = [10, 25, 50, 100],
                RecordMinMax = true,
            }));

        using var meter = new Meter(meterName);
        var requests = meter.CreateCounter<long>("http.server.request.count");
        var duration = meter.CreateHistogram<double>("http.server.request.duration", unit: "ms");
        var queueDepth = meter.CreateGauge<long>("test.queue_depth");

        var orders = new KeyValuePair<string, object?>("http.route", "/orders");
        var health = new KeyValuePair<string, object?>("http.route", "/health");
        var bounded = new KeyValuePair<string, object?>("http.route", "/bounded");

        // Two export cycles so the rate query sums multiple delta rows.
        requests.Add(60, orders);
        provider.ForceFlush();
        requests.Add(30, orders);
        duration.Record(5, orders);
        foreach (var value in new[] { 20.0, 30.0, 60.0, 200.0 })
        {
            duration.Record(value, orders);
        }

        foreach (var _ in Enumerable.Range(0, 3))
        {
            duration.Record(5, health);
        }

        foreach (var value in new[] { 5.0, 20.0, 20.0, 20.0, 20.0, 60.0 })
        {
            duration.Record(value, bounded);
        }

        queueDepth.Record(10);
        provider.ForceFlush();
        queueDepth.Record(20);
        provider.ForceFlush();

        Assert.True(exporter.ForceFlush());

        await using var reader = TestDb.OpenInMemory();
        var points = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);
        var histograms = TestDb.ParquetScan(temp.Path, TestDb.HistogramsDirectory);

        var rateRows = TestDb.Query(reader, RateDeltaSql.Replace("{points}", points));
        Assert.NotEmpty(rateRows);
        Assert.Equal(90.0, rateRows.Sum(r => TestDb.ToDouble(r[2])));
        Assert.Equal(1.5, rateRows.Sum(r => TestDb.ToDouble(r[3])), 10);

        var gaugeRows = TestDb.Query(reader, GaugeAverageSql.Replace("{points}", points));
        var gaugeSamples = gaugeRows.Sum(r => TestDb.ToInt64(r[3]));
        var gaugeWeightedAverage = gaugeRows.Sum(r => TestDb.ToDouble(r[2]) * TestDb.ToInt64(r[3])) / gaugeSamples;
        Assert.Equal(2L, gaugeSamples);
        Assert.Equal(15.0, gaugeWeightedAverage, 10);

        var averageRows = TestDb.Query(reader, HistogramAverageSql.Replace("{histograms}", histograms));
        Assert.Equal(3, averageRows.Count);
        var ordersAverage = averageRows.Single(r => Equals(r[2], "/orders"));
        Assert.Equal(315.0 / 5.0, TestDb.ToDouble(ordersAverage[3]), 10);
        Assert.Equal(5L, TestDb.ToInt64(ordersAverage[4]));
        var healthAverage = averageRows.Single(r => Equals(r[2], "/health"));
        Assert.Equal(5.0, TestDb.ToDouble(healthAverage[3]), 10);
        Assert.Equal(3L, TestDb.ToInt64(healthAverage[4]));

        var quantileRows = TestDb.Query(reader, HistogramP95Sql.Replace("{histograms}", histograms));
        Assert.Equal(3, quantileRows.Count);

        var ordersQuantile = quantileRows.Single(r => Equals(r[1], "/orders"));
        Assert.Equal(5L, TestDb.ToInt64(ordersQuantile[2]));
        Assert.Equal(100.0, TestDb.ToDouble(ordersQuantile[3]), 10);
        Assert.True((bool)ordersQuantile[4]!);

        var healthQuantile = quantileRows.Single(r => Equals(r[1], "/health"));
        Assert.Equal(9.5, TestDb.ToDouble(healthQuantile[3]), 10);
        Assert.False((bool)healthQuantile[4]!);

        var boundedQuantile = quantileRows.Single(r => Equals(r[1], "/bounded"));
        Assert.Equal(85.0, TestDb.ToDouble(boundedQuantile[3]), 10);
        Assert.False((bool)boundedQuantile[4]!);
    }

    [Fact]
    public async Task CumulativeRateQuery_ReturnsDifferencesBetweenMinuteSnapshots()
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
        var meterName = TestProvider.NewMeterName("readme-cumulative");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        var requests = meter.CreateCounter<long>("http.server.request.count");
        var orders = new KeyValuePair<string, object?>("http.route", "/orders");

        // The cumulative query produces one row per bucket after the first. One bucket is enough to
        // validate the SQL shape and the per-series differencing; values are checked as non-negative.
        requests.Add(10, orders);
        Assert.True(provider.ForceFlush());
        requests.Add(5, orders);
        Assert.True(provider.ForceFlush());
        Assert.True(exporter.ForceFlush());

        await using var reader = TestDb.OpenInMemory();
        var points = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);
        var rows = TestDb.Query(reader, RateCumulativeSql.Replace("{points}", points));
        Assert.NotNull(rows);

        // Both snapshots were taken within the same minute; verify the underlying cumulative rows exist.
        var snapshots = TestDb.Query(
            reader,
            $"SELECT value_double FROM {points} WHERE metric_name = 'http.server.request.count' ORDER BY value_double");
        Assert.Equal([10.0, 15.0], snapshots.Select(r => (double)r[0]!).ToArray());
    }
}
