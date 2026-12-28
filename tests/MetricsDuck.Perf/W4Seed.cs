using System.Globalization;
using DuckDB.NET.Data;
using MetricsDuck.Internal;

namespace MetricsDuck.Perf;

internal sealed record W4SeedInfo(
    int Files,
    long Bytes,
    long ActiveRows,
    int ActiveFiles,
    int ExpiredFiles);

internal static class W4Seed
{
    public const int ActiveDays = 14;
    public const int ExpiredDays = 2;
    public const int FragmentsPerDay = 50;
    public const int RowsPerFragment = 500;
    public const string SeedMetricName = "w4.seed.metric";

    public static W4SeedInfo Seed(string dataDirectory)
    {
        _ = Directory.CreateDirectory(dataDirectory);
        var tableDirectory = Path.Combine(dataDirectory, MetricsDuckSchema.Tables.MetricPoints);
        _ = Directory.CreateDirectory(tableDirectory);
        var today = DateOnly.FromDateTime(DateTimeOffset.UtcNow.UtcDateTime);
        var oldWriteTime = DateTime.UtcNow.AddHours(-2);
        long activeRows = 0;
        long totalBytes = 0;
        var activeFiles = 0;
        var expiredFiles = 0;

        var partitions = new List<(DateOnly Date, bool Expired)>(ActiveDays + ExpiredDays);
        for (var day = 0; day < ActiveDays; day++)
        {
            partitions.Add((today.AddDays(-day), false));
        }

        for (var day = ActiveDays + 1; day <= ActiveDays + ExpiredDays; day++)
        {
            partitions.Add((today.AddDays(-day), true));
        }

        foreach (var (date, expired) in partitions)
        {
            var partitionDirectory = Path.Combine(
                tableDirectory,
                string.Create(CultureInfo.InvariantCulture, $"date={date:yyyy-MM-dd}"));
            _ = Directory.CreateDirectory(partitionDirectory);

            var firstPath = Path.Combine(
                partitionDirectory,
                string.Create(CultureInfo.InvariantCulture, $"part-seed-{date:yyyyMMdd}-000.parquet"));
            WriteFragment(firstPath, date);

            for (var fragment = 1; fragment < FragmentsPerDay; fragment++)
            {
                var target = Path.Combine(
                    partitionDirectory,
                    string.Create(CultureInfo.InvariantCulture, $"part-seed-{date:yyyyMMdd}-{fragment:D3}.parquet"));
                File.Copy(firstPath, target, overwrite: true);
            }

            foreach (var file in Directory.EnumerateFiles(partitionDirectory, "*.parquet"))
            {
                File.SetLastWriteTimeUtc(file, oldWriteTime);
                totalBytes += new FileInfo(file).Length;
            }

            if (expired)
            {
                expiredFiles += FragmentsPerDay;
            }
            else
            {
                activeFiles += FragmentsPerDay;
                activeRows += (long)FragmentsPerDay * RowsPerFragment;
            }
        }

        File.WriteAllText(
            Path.Combine(dataDirectory, MetricsDuckSchema.SchemaFileName),
            string.Create(CultureInfo.InvariantCulture, $$"""{"schema_version": {{MetricsDuckSchema.SchemaVersion}}}"""));

        return new W4SeedInfo(
            activeFiles + expiredFiles,
            totalBytes,
            activeRows,
            activeFiles,
            expiredFiles);
    }

    private static void WriteFragment(string path, DateOnly date)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        var timestamp = string.Create(CultureInfo.InvariantCulture, $"{date:yyyy-MM-dd} 00:00:00+00");
        command.CommandText = $"""
            SET TimeZone = 'UTC';
            COPY (
                SELECT
                    TIMESTAMPTZ '{timestamp}' + (i * INTERVAL 1 SECOND) AS ts_utc,
                    '{SeedMetricName}' AS metric_name,
                    '1' AS metric_unit,
                    'LongSum' AS instrument_kind,
                    'Delta' AS temporality,
                    i::DOUBLE AS value_double,
                    map(
                        ['region', 'zone', 'route', 'method', 'status', 'pod', 'shard', 'tier'],
                        ['r' || (i % 5), 'z' || (i % 4), '/w4/' || i, 'GET', '200', 'p' || (i % 50), (i % 17)::VARCHAR, 't' || (i % 3)]
                    ) AS attributes,
                    map(
                        ['service.name', 'service.instance.id', 'deployment.environment', 'host.name'],
                        ['metrics-duck-perf', 'w4-seed', 'perf', 'HOST']
                    ) AS resource_attrs,
                    false AS is_overflow
                FROM range({RowsPerFragment}) t(i)
            ) TO {DuckDbSql.PathLiteral(path)} (FORMAT PARQUET, COMPRESSION ZSTD);
            """;
        _ = command.ExecuteNonQuery();
    }
}
