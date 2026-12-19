using System.Diagnostics;
using System.Globalization;
using DuckDB.NET.Data;

namespace MetricsDuck.Sample;

internal sealed record DashboardSnapshot(
    DateTimeOffset GeneratedAtUtc,
    string DataDirectory,
    int WindowMinutes,
    int BucketSeconds,
    long WindowStartedAtMs,
    long WindowEndedAtMs,
    bool HasData,
    double? DataAgeSeconds,
    long OverflowPoints,
    long QueryDurationMs,
    DashboardSummary Summary,
    IReadOnlyList<RequestBucket> RequestSeries,
    IReadOnlyList<LatencyPoint> HttpLatencySeries,
    IReadOnlyList<LatencyPoint> PaymentLatencySeries,
    IReadOnlyList<PaymentBucket> PaymentDistribution,
    IReadOnlyList<ChannelCount> OrdersByChannel,
    IReadOnlyList<StatusCount> OrdersByStatus,
    IReadOnlyList<GaugePoint> ActivePaymentsSeries,
    IReadOnlyList<ExemplarRow> Exemplars,
    IReadOnlyList<TableStats> Tables);

internal sealed record DashboardSummary(
    long Requests,
    long ClientErrors,
    long ServerErrors,
    double? AvgHttpLatencyMs,
    double OrdersCreated,
    double? AvgPaymentLatencyMs);

internal sealed record RequestBucket(long BucketMs, string StatusClass, long Requests);

internal sealed record LatencyPoint(long BucketMs, double ValueMs);

internal sealed record PaymentBucket(long BucketIndex, double? LowerMs, double? UpperMs, long Count);

internal sealed record ChannelCount(string Channel, double Value);

internal sealed record StatusCount(string Status, double Value);

internal sealed record GaugePoint(long BucketMs, double AvgValue, double MaxValue);

internal sealed record ExemplarRow(long TsMs, string MetricName, double Value, string? TraceId, string? SpanId);

internal sealed record TableStats(string Table, long Rows, int Files, long Bytes);

internal static class DashboardEndpoints
{
    public static void MapDashboard(this WebApplication app, string dataDirectory)
    {
        app.MapGet("/dashboard", () => Results.Redirect("/dashboard/index.html"));

        app.MapGet("/dashboard/fragment", async (int? minutes) =>
        {
            var windowMinutes = Math.Clamp(minutes ?? 15, 5, 1440);
            try
            {
                var (snapshot, error) = await LoadSnapshotAsync(dataDirectory, windowMinutes).ConfigureAwait(false);
                var html = snapshot is not null
                    ? DashboardHtml.RenderFragment(snapshot)
                    : DashboardHtml.RenderError(error?.Message ?? "Unknown error.");
                return Results.Content(html, "text/html; charset=utf-8");
            }
            catch (Exception ex)
            {
                return Results.Content(DashboardHtml.RenderError(ex.Message), "text/html; charset=utf-8");
            }
        });

        app.MapGet("/api/dashboard", async (int? minutes) =>
        {
            var windowMinutes = Math.Clamp(minutes ?? 15, 5, 1440);
            var (snapshot, error) = await LoadSnapshotAsync(dataDirectory, windowMinutes).ConfigureAwait(false);
            return snapshot is not null
                ? Results.Ok(snapshot)
                : Results.Json(
                    new { error = "Failed to query the Parquet dataset.", detail = error?.Message },
                    statusCode: StatusCodes.Status500InternalServerError);
        });
    }

    private static async Task<(DashboardSnapshot? Snapshot, Exception? Error)> LoadSnapshotAsync(string dataDirectory, int windowMinutes)
    {
        Exception? lastError = null;
        for (var attempt = 0; attempt < 3; attempt++)
        {
            try
            {
                return (DashboardQuery.BuildSnapshot(dataDirectory, windowMinutes, DateTimeOffset.UtcNow), null);
            }
            catch (Exception ex) when (ex is DuckDBException or IOException)
            {
                lastError = ex;
                await Task.Delay(150).ConfigureAwait(false);
            }
        }

        return (null, lastError);
    }
}

internal static class DashboardQuery
{
    private const int ExemplarLimit = 12;

    public static DashboardSnapshot BuildSnapshot(string dataDirectory, int windowMinutes, DateTimeOffset now)
    {
        var stopwatch = Stopwatch.StartNew();
        var bucketSeconds = ResolveBucketSeconds(windowMinutes);
        var startMs = now.AddMinutes(-windowMinutes).ToUnixTimeMilliseconds();
        var endMs = now.ToUnixTimeMilliseconds();
        var cutoff = TimestampLiteral(now.AddMinutes(-windowMinutes));

        using var duckDb = OpenConnection();
        var pointsAvailable = HasFiles(dataDirectory, "otel_metric_points");
        var histogramsAvailable = HasFiles(dataDirectory, "otel_histograms");
        var exemplarsAvailable = HasFiles(dataDirectory, "otel_exemplars");

        // Load each table once per snapshot into temporary in-memory tables; rendering then runs
        // a dozen small queries against DuckDB memory instead of rescanning Parquet files.
        if (pointsAvailable)
        {
            ExecuteNonQuery(
                duckDb,
                $"CREATE TEMP TABLE points AS SELECT ts_utc, metric_name, attributes, value_double, is_overflow FROM {Source(dataDirectory, "otel_metric_points")};");
        }

        if (histogramsAvailable)
        {
            ExecuteNonQuery(
                duckDb,
                $"CREATE TEMP TABLE histograms AS SELECT ts_utc, metric_name, temporality, count, sum_double, attributes, explicit_bounds, bucket_counts FROM {Source(dataDirectory, "otel_histograms")};");
        }

        if (exemplarsAvailable)
        {
            ExecuteNonQuery(
                duckDb,
                $"CREATE TEMP TABLE exemplars AS SELECT ts_utc, metric_name, value_double, trace_id, span_id FROM {Source(dataDirectory, "otel_exemplars")};");
        }

        var tables = new List<TableStats>();
        foreach (var (table, tempTable, available) in new[]
        {
            ("otel_metric_points", "points", pointsAvailable),
            ("otel_histograms", "histograms", histogramsAvailable),
            ("otel_exemplars", "exemplars", exemplarsAvailable),
        })
        {
            var tableDirectory = Path.Combine(dataDirectory, table);
            var files = Directory.Exists(tableDirectory)
                ? Directory.GetFiles(tableDirectory, "*.parquet", SearchOption.AllDirectories)
                : [];
            var bytes = files.Sum(static file => new FileInfo(file).Length);
            var rows = available ? ReadScalarInt64(duckDb, $"SELECT CAST(COALESCE(count(*), 0) AS BIGINT) FROM {tempTable};") : 0;
            tables.Add(new TableStats(table, rows, files.Length, bytes));
        }

        var hasData = tables.Any(static table => table.Rows > 0);
        if (!hasData)
        {
            return EmptySnapshot(now, dataDirectory, windowMinutes, bucketSeconds, startMs, endMs, stopwatch.ElapsedMilliseconds, tables);
        }

        var summary = new DashboardSummary(0, 0, 0, null, 0, null);
        var requestSeries = new List<RequestBucket>();
        var httpLatency = new List<LatencyPoint>();
        var paymentLatency = new List<LatencyPoint>();
        var paymentDistribution = new List<PaymentBucket>();
        var ordersByChannel = new List<ChannelCount>();
        var ordersByStatus = new List<StatusCount>();
        var activePayments = new List<GaugePoint>();
        var exemplars = new List<ExemplarRow>();
        long overflowPoints = 0;
        long? latestMs = null;

        if (histogramsAvailable)
        {
            summary = QueryHttpSummary(duckDb, cutoff);
            var avgPayment = ReadNullableDouble(
                duckDb,
                "SELECT SUM(sum_double) / NULLIF(SUM(count), 0) FROM histograms " +
                $"WHERE metric_name = 'sample.payment.duration' AND temporality = 'Delta' AND ts_utc >= {cutoff};");
            summary = summary with { AvgPaymentLatencyMs = avgPayment };
            requestSeries = QueryRequestSeries(duckDb, cutoff, bucketSeconds);
            httpLatency = QueryP95Series(duckDb, cutoff, bucketSeconds, "http.server.request.duration", 1000.0);
            paymentLatency = QueryP95Series(duckDb, cutoff, bucketSeconds, "sample.payment.duration", 1.0);
            paymentDistribution = QueryPaymentDistribution(duckDb, cutoff);
            latestMs = MaxTimestamp(latestMs, ReadNullableInt64(
                duckDb, "SELECT CAST(round(epoch(max(ts_utc)) * 1000) AS BIGINT) FROM histograms;"));
        }

        if (pointsAvailable)
        {
            (ordersByChannel, ordersByStatus, var ordersTotal) = QueryOrders(duckDb, cutoff);
            summary = summary with { OrdersCreated = ordersTotal };
            activePayments = QueryActivePayments(duckDb, cutoff, bucketSeconds);
            overflowPoints = ReadScalarInt64(
                duckDb, "SELECT CAST(COALESCE(count(*), 0) AS BIGINT) FROM points WHERE is_overflow;");
            latestMs = MaxTimestamp(latestMs, ReadNullableInt64(
                duckDb, "SELECT CAST(round(epoch(max(ts_utc)) * 1000) AS BIGINT) FROM points;"));
        }

        if (exemplarsAvailable)
        {
            exemplars = QueryExemplars(duckDb, cutoff);
            latestMs = MaxTimestamp(latestMs, ReadNullableInt64(
                duckDb, "SELECT CAST(round(epoch(max(ts_utc)) * 1000) AS BIGINT) FROM exemplars;"));
        }

        double? dataAgeSeconds = latestMs is { } latest
            ? Math.Max(0, (endMs - latest) / 1000.0)
            : null;

        return new DashboardSnapshot(
            now,
            dataDirectory,
            windowMinutes,
            bucketSeconds,
            startMs,
            endMs,
            true,
            dataAgeSeconds,
            overflowPoints,
            stopwatch.ElapsedMilliseconds,
            summary,
            requestSeries,
            httpLatency,
            paymentLatency,
            paymentDistribution,
            ordersByChannel,
            ordersByStatus,
            activePayments,
            exemplars,
            tables);
    }

    private static DashboardSnapshot EmptySnapshot(
        DateTimeOffset now,
        string dataDirectory,
        int windowMinutes,
        int bucketSeconds,
        long startMs,
        long endMs,
        long queryDurationMs,
        List<TableStats> tables) =>
        new(
            now,
            dataDirectory,
            windowMinutes,
            bucketSeconds,
            startMs,
            endMs,
            false,
            null,
            0,
            queryDurationMs,
            new DashboardSummary(0, 0, 0, null, 0, null),
            [],
            [],
            [],
            [],
            [],
            [],
            [],
            [],
            tables);

    private static int ResolveBucketSeconds(int windowMinutes) => windowMinutes switch
    {
        <= 15 => 15,
        <= 60 => 60,
        <= 360 => 300,
        _ => 900,
    };

    private static DuckDBConnection OpenConnection()
    {
        var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SET TimeZone = 'UTC';";
        command.ExecuteNonQuery();
        return connection;
    }

    private static DashboardSummary QueryHttpSummary(DuckDBConnection connection, string cutoff)
    {
        var sql =
            $"SELECT CAST(COALESCE(SUM(count), 0) AS BIGINT), " +
            "CAST(COALESCE(SUM(CASE WHEN TRY_CAST(attributes['http.response.status_code'] AS INTEGER) BETWEEN 400 AND 499 THEN count ELSE 0 END), 0) AS BIGINT), " +
            "CAST(COALESCE(SUM(CASE WHEN TRY_CAST(attributes['http.response.status_code'] AS INTEGER) >= 500 THEN count ELSE 0 END), 0) AS BIGINT), " +
            "SUM(sum_double) * 1000.0 / NULLIF(SUM(count), 0) " +
            "FROM histograms " +
            $"WHERE metric_name = 'http.server.request.duration' AND temporality = 'Delta' AND ts_utc >= {cutoff};";

        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        if (!reader.Read())
        {
            return new DashboardSummary(0, 0, 0, null, 0, null);
        }

        return new DashboardSummary(
            AsInt64(reader.GetValue(0)),
            AsInt64(reader.GetValue(1)),
            AsInt64(reader.GetValue(2)),
            AsNullableDouble(reader.GetValue(3)),
            0,
            null);
    }

    private static List<RequestBucket> QueryRequestSeries(DuckDBConnection connection, string cutoff, int bucketSeconds)
    {
        var sql =
            $"SELECT {BucketMillisExpression(bucketSeconds)} AS bucket_ms, " +
            "CASE " +
            "WHEN TRY_CAST(attributes['http.response.status_code'] AS INTEGER) >= 500 THEN '5xx' " +
            "WHEN TRY_CAST(attributes['http.response.status_code'] AS INTEGER) >= 400 THEN '4xx' " +
            "ELSE 'ok' END AS status_class, " +
            "CAST(SUM(count) AS BIGINT) AS requests " +
            "FROM histograms " +
            $"WHERE metric_name = 'http.server.request.duration' AND temporality = 'Delta' AND ts_utc >= {cutoff} " +
            "GROUP BY 1, 2 ORDER BY 1, 2;";

        var rows = new List<RequestBucket>();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            rows.Add(new RequestBucket(
                AsInt64(reader.GetValue(0)),
                AsString(reader.GetValue(1)),
                AsInt64(reader.GetValue(2))));
        }

        return rows;
    }

    private static List<LatencyPoint> QueryP95Series(
        DuckDBConnection connection,
        string cutoff,
        int bucketSeconds,
        string metricName,
        double scale)
    {
        // Approximate p95 per time bucket from explicit histogram buckets, using linear
        // interpolation inside the selected bucket (same method as the README SQL).
        var sql =
            $"WITH expanded AS (" +
            $"  SELECT {BucketMillisExpression(bucketSeconds)} AS bucket_ms, " +
            "         h.explicit_bounds, " +
            "         CAST(u.bucket_index - 1 AS BIGINT) AS bucket_index, " +
            "         u.bucket_count " +
            "  FROM histograms AS h, " +
            "       unnest(h.bucket_counts) WITH ORDINALITY AS u(bucket_count, bucket_index) " +
            $"  WHERE h.metric_name = {SqlLiteral(metricName)} AND h.temporality = 'Delta' AND h.ts_utc >= {cutoff}" +
            "), merged AS (" +
            "  SELECT bucket_ms, explicit_bounds, bucket_index, SUM(bucket_count) AS bucket_count " +
            "  FROM expanded GROUP BY ALL" +
            "), cumulative AS (" +
            "  SELECT bucket_ms, explicit_bounds, bucket_index, bucket_count, " +
            "         SUM(bucket_count) OVER (PARTITION BY bucket_ms ORDER BY bucket_index) AS cumulative_count, " +
            "         SUM(bucket_count) OVER (PARTITION BY bucket_ms) AS total_count " +
            "  FROM merged" +
            "), ranked AS (" +
            "  SELECT bucket_ms, total_count, cumulative_count - bucket_count AS prev_cumulative, " +
            "         CASE WHEN bucket_index = 0 THEN 0.0 ELSE explicit_bounds[bucket_index] END AS lower_bound, " +
            "         CASE WHEN bucket_index < len(explicit_bounds) THEN explicit_bounds[bucket_index + 1] ELSE NULL END AS upper_bound, " +
            "         bucket_count, " +
            "         ROW_NUMBER() OVER (PARTITION BY bucket_ms ORDER BY bucket_index) AS rn " +
            "  FROM cumulative " +
            "  WHERE total_count > 0 AND cumulative_count >= 0.95 * total_count" +
            ")" +
            "SELECT bucket_ms, " +
            "       CASE WHEN upper_bound IS NULL THEN lower_bound " +
            "            ELSE lower_bound + (upper_bound - lower_bound) * (0.95 * total_count - prev_cumulative) / bucket_count " +
            $"       END * {scale.ToString("R", CultureInfo.InvariantCulture)} AS p95 " +
            "FROM ranked WHERE rn = 1 ORDER BY 1;";

        var rows = new List<LatencyPoint>();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            rows.Add(new LatencyPoint(AsInt64(reader.GetValue(0)), AsDouble(reader.GetValue(1))));
        }

        return rows;
    }

    private static List<PaymentBucket> QueryPaymentDistribution(DuckDBConnection connection, string cutoff)
    {
        var sql =
            "SELECT bucket_index, " +
            "       CASE WHEN bucket_index = 0 THEN NULL ELSE explicit_bounds[bucket_index] END AS lower_ms, " +
            "       CASE WHEN bucket_index < len(explicit_bounds) THEN explicit_bounds[bucket_index + 1] ELSE NULL END AS upper_ms, " +
            "       bucket_count " +
            "FROM (" +
            "  SELECT explicit_bounds, " +
            "         CAST(u.bucket_index - 1 AS BIGINT) AS bucket_index, " +
            "         CAST(SUM(u.bucket_count) AS BIGINT) AS bucket_count " +
            "  FROM histograms AS h, " +
            "       unnest(h.bucket_counts) WITH ORDINALITY AS u(bucket_count, bucket_index) " +
            $"  WHERE h.metric_name = 'sample.payment.duration' AND h.temporality = 'Delta' AND h.ts_utc >= {cutoff} " +
            "  GROUP BY explicit_bounds, bucket_index" +
            ") ORDER BY bucket_index;";

        var rows = new List<PaymentBucket>();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            rows.Add(new PaymentBucket(
                AsInt64(reader.GetValue(0)),
                AsNullableDouble(reader.GetValue(1)),
                AsNullableDouble(reader.GetValue(2)),
                AsInt64(reader.GetValue(3))));
        }

        return rows;
    }

    private static (List<ChannelCount> Channels, List<StatusCount> Statuses, double Total) QueryOrders(
        DuckDBConnection connection,
        string cutoff)
    {
        var sql =
            "SELECT COALESCE(attributes['order.channel'], 'unknown') AS channel, " +
            "       COALESCE(attributes['order.status'], 'unknown') AS status, " +
            "       COALESCE(SUM(value_double), 0.0) AS total " +
            "FROM points " +
            $"WHERE metric_name = 'sample.orders.created' AND ts_utc >= {cutoff} " +
            "GROUP BY ALL ORDER BY total DESC;";

        var channels = new Dictionary<string, double>(StringComparer.Ordinal);
        var statuses = new Dictionary<string, double>(StringComparer.Ordinal);
        var total = 0.0;

        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            var channel = AsString(reader.GetValue(0));
            var status = AsString(reader.GetValue(1));
            var value = AsDouble(reader.GetValue(2));
            channels[channel] = channels.GetValueOrDefault(channel) + value;
            statuses[status] = statuses.GetValueOrDefault(status) + value;
            total += value;
        }

        return (
            channels.OrderByDescending(static pair => pair.Value).Select(static pair => new ChannelCount(pair.Key, pair.Value)).ToList(),
            statuses.OrderByDescending(static pair => pair.Value).Select(static pair => new StatusCount(pair.Key, pair.Value)).ToList(),
            total);
    }

    private static List<GaugePoint> QueryActivePayments(DuckDBConnection connection, string cutoff, int bucketSeconds)
    {
        var sql =
            $"SELECT {BucketMillisExpression(bucketSeconds)} AS bucket_ms, " +
            "       AVG(value_double) AS avg_value, " +
            "       MAX(value_double) AS max_value " +
            "FROM points " +
            $"WHERE metric_name = 'sample.payments.active' AND ts_utc >= {cutoff} " +
            "GROUP BY 1 ORDER BY 1;";

        var rows = new List<GaugePoint>();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            rows.Add(new GaugePoint(
                AsInt64(reader.GetValue(0)),
                AsDouble(reader.GetValue(1)),
                AsDouble(reader.GetValue(2))));
        }

        return rows;
    }

    private static List<ExemplarRow> QueryExemplars(DuckDBConnection connection, string cutoff)
    {
        var sql =
            "SELECT CAST(round(epoch(ts_utc) * 1000) AS BIGINT) AS ts_ms, " +
            "       metric_name, value_double, trace_id, span_id " +
            "FROM exemplars " +
            $"WHERE ts_utc >= {cutoff} ORDER BY ts_utc DESC LIMIT {ExemplarLimit};";

        var rows = new List<ExemplarRow>();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            rows.Add(new ExemplarRow(
                AsInt64(reader.GetValue(0)),
                AsString(reader.GetValue(1)),
                AsDouble(reader.GetValue(2)),
                AsNullableString(reader.GetValue(3)),
                AsNullableString(reader.GetValue(4))));
        }

        return rows;
    }

    private static string BucketMillisExpression(int bucketSeconds) =>
        $"CAST(round(epoch(time_bucket(INTERVAL '{bucketSeconds.ToString(CultureInfo.InvariantCulture)} seconds', ts_utc)) * 1000) AS BIGINT)";

    private static string Source(string dataDirectory, string table) =>
        $"read_parquet({SqlLiteral(Path.Combine(dataDirectory, table, "**", "*.parquet"))}, hive_partitioning = true)";

    private static bool HasFiles(string dataDirectory, string table)
    {
        var tableDirectory = Path.Combine(dataDirectory, table);
        return Directory.Exists(tableDirectory)
            && Directory.GetFiles(tableDirectory, "*.parquet", SearchOption.AllDirectories).Length > 0;
    }

    private static long? MaxTimestamp(long? current, long? candidate) =>
        candidate is null ? current : current is null ? candidate : Math.Max(current.Value, candidate.Value);

    private static void ExecuteNonQuery(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static long ReadScalarInt64(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return AsInt64(command.ExecuteScalar());
    }

    private static long? ReadNullableInt64(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var value = command.ExecuteScalar();
        return value is null or DBNull ? null : AsInt64(value);
    }

    private static double? ReadNullableDouble(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return AsNullableDouble(command.ExecuteScalar());
    }

    private static long AsInt64(object? value) => value switch
    {
        null or DBNull => 0,
        Int128 big => (long)big,
        UInt128 unsignedBig => (long)unsignedBig,
        _ => Convert.ToInt64(value, CultureInfo.InvariantCulture),
    };

    private static double AsDouble(object? value) =>
        value is null or DBNull ? 0 : Convert.ToDouble(value, CultureInfo.InvariantCulture);

    private static double? AsNullableDouble(object? value) =>
        value is null or DBNull ? null : Convert.ToDouble(value, CultureInfo.InvariantCulture);

    private static string AsString(object? value) =>
        value is null or DBNull ? string.Empty : Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;

    private static string? AsNullableString(object? value) =>
        value is null or DBNull ? null : Convert.ToString(value, CultureInfo.InvariantCulture);

    private static string TimestampLiteral(DateTimeOffset value) =>
        "TIMESTAMPTZ '" + value.ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss+00", CultureInfo.InvariantCulture) + "'";

    private static string SqlLiteral(string value) =>
        "'" + value.Replace('\\', '/').Replace("'", "''", StringComparison.Ordinal) + "'";
}
