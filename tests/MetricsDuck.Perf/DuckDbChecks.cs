using System.Diagnostics;
using System.Globalization;
using DuckDB.NET.Data;

namespace MetricsDuck.Perf;

internal static class DuckDbChecks
{
    private static readonly string[] Tables =
    [
        MetricsDuckSchema.Tables.MetricPoints,
        MetricsDuckSchema.Tables.Histograms,
        MetricsDuckSchema.Tables.Exemplars,
    ];

    public static RowCounts CountRows(
        string dataDirectory,
        long? expectedPoints,
        long? expectedHistograms,
        long? minimumExemplars)
    {
        var points = CountTableRows(dataDirectory, MetricsDuckSchema.Tables.MetricPoints);
        var histograms = CountTableRows(dataDirectory, MetricsDuckSchema.Tables.Histograms);
        var exemplars = CountTableRows(dataDirectory, MetricsDuckSchema.Tables.Exemplars);

        var match = (expectedPoints is null || points == expectedPoints)
            && (expectedHistograms is null || histograms == expectedHistograms)
            && (minimumExemplars is null || exemplars >= minimumExemplars);

        return new RowCounts
        {
            Points = points,
            Histograms = histograms,
            Exemplars = exemplars,
            ExpectedPoints = expectedPoints,
            ExpectedHistograms = expectedHistograms,
            MinimumExemplars = minimumExemplars,
            Match = match,
        };
    }

    public static FileSummary SummarizeFiles(string dataDirectory)
    {
        var filesByTable = new Dictionary<string, int>(StringComparer.Ordinal);
        var bytesByTable = new Dictionary<string, long>(StringComparer.Ordinal);
        var totalFiles = 0;
        var totalBytes = 0L;

        foreach (var table in Tables)
        {
            var tableDirectory = Path.Combine(dataDirectory, table);
            var files = 0;
            var bytes = 0L;
            if (Directory.Exists(tableDirectory))
            {
                foreach (var file in Directory.EnumerateFiles(tableDirectory, "*.parquet", SearchOption.AllDirectories))
                {
                    files++;
                    bytes += new FileInfo(file).Length;
                }
            }

            filesByTable.Add(table, files);
            bytesByTable.Add(table, bytes);
            totalFiles += files;
            totalBytes += bytes;
        }

        return new FileSummary
        {
            TotalFiles = totalFiles,
            TotalBytes = totalBytes,
            FilesByTable = filesByTable,
            BytesByTable = bytesByTable,
        };
    }

    public static ReaderQueryResult MeasureReaderQuery(string dataDirectory, int repetitions = 3)
    {
        var glob = ParquetGlob(dataDirectory, MetricsDuckSchema.Tables.MetricPoints);
        var sql = $"SELECT metric_name, COUNT(*) AS samples, SUM(value_double) AS total FROM read_parquet({SqlLiteral(glob)}, hive_partitioning = true) GROUP BY metric_name ORDER BY metric_name";
        var samples = new List<double>(repetitions);

        for (var i = 0; i < repetitions; i++)
        {
            var stopwatch = Stopwatch.StartNew();
            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                _ = reader.GetValue(0);
            }

            stopwatch.Stop();
            samples.Add(stopwatch.Elapsed.TotalMilliseconds);
        }

        return new ReaderQueryResult
        {
            Table = MetricsDuckSchema.Tables.MetricPoints,
            Sql = sql,
            SamplesMs = samples.Select(static value => Math.Round(value, 3)).ToList(),
            MedianMs = Math.Round(TimingSummary.Median(samples), 3),
        };
    }

    private static long CountTableRows(string dataDirectory, string table)
    {
        var tableDirectory = Path.Combine(dataDirectory, table);
        if (!Directory.Exists(tableDirectory) || !Directory.EnumerateFiles(tableDirectory, "*.parquet", SearchOption.AllDirectories).Any())
        {
            return 0;
        }

        var glob = ParquetGlob(dataDirectory, table);
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM read_parquet({SqlLiteral(glob)}, hive_partitioning = true)";
        var result = command.ExecuteScalar();
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    private static string ParquetGlob(string dataDirectory, string table)
    {
        return $"{Path.GetFullPath(dataDirectory).Replace('\\', '/')}/{table}/**/*.parquet";
    }

    private static string SqlLiteral(string value)
    {
        return "'" + value.Replace("'", "''", StringComparison.Ordinal) + "'";
    }
}
