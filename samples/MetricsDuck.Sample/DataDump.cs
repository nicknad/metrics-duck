using System.Collections;
using System.Globalization;
using DuckDB.NET.Data;

namespace MetricsDuck.Sample;

/// <summary>
/// Opens its own in-memory DuckDB connection against the exported Parquet glob (the same
/// read path a dashboard would use) and prints schema, counts, facts, and sample rows.
/// </summary>
internal static class DataDump
{
    private const int SampleRowCount = 5;
    private const int MaxCellWidth = 80;

    public static int Run(string dataDirectory)
    {
        Console.WriteLine($"Data directory: {dataDirectory}");

        if (!Directory.Exists(dataDirectory))
        {
            Console.WriteLine("Directory does not exist yet. Run the sample (optionally with --simulate) and wait a few seconds for the first flush.");
            return 0;
        }

        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        ExecuteNonQuery(connection, "SET TimeZone = 'UTC';");

        var tables = new[]
        {
            ("otel_metric_points", "ts_utc"),
            ("otel_histograms", "ts_utc"),
            ("otel_exemplars", "ts_utc"),
        };

        var anyFiles = false;
        foreach (var (table, orderColumn) in tables)
        {
            var tableDirectory = Path.Combine(dataDirectory, table);
            var glob = Path.Combine(tableDirectory, "**", "*.parquet");
            var files = Directory.Exists(tableDirectory)
                ? Directory.GetFiles(tableDirectory, "*.parquet", SearchOption.AllDirectories)
                : [];

            if (files.Length == 0)
            {
                Console.WriteLine();
                Console.WriteLine($"== {table}: no Parquet files yet ==");
                continue;
            }

            anyFiles = true;
            var totalBytes = files.Sum(static file => new FileInfo(file).Length);
            var globLiteral = SqlLiteral(glob);

            Console.WriteLine();
            Console.WriteLine(
                $"== {table}: {ReadScalar(connection, $"SELECT count(*) FROM read_parquet({globLiteral}, hive_partitioning = true);"):N0} rows, " +
                $"{files.Length} file(s), {totalBytes:N0} bytes ==");

            Console.WriteLine("columns:");
            PrintTable(connection, $"SELECT * FROM read_parquet({globLiteral}, hive_partitioning = true) LIMIT 0;");

            Console.WriteLine($"sample rows (first {SampleRowCount} by {orderColumn}):");
            PrintTable(
                connection,
                $"SELECT * FROM read_parquet({globLiteral}, hive_partitioning = true) ORDER BY {orderColumn} LIMIT {SampleRowCount};");

            Console.WriteLine("row counts by metric_name:");
            PrintTable(
                connection,
                $"SELECT metric_name, count(*) AS row_count FROM read_parquet({globLiteral}, hive_partitioning = true) GROUP BY 1 ORDER BY 2 DESC LIMIT 20;");
        }

        if (!anyFiles)
        {
            Console.WriteLine();
            Console.WriteLine("No Parquet files found yet. Run the sample (optionally with --simulate) and wait at least one flush window.");
            return 0;
        }

        Console.WriteLine();
        Console.WriteLine("== facts ==");
        if (HasParquetFiles(dataDirectory, "otel_metric_points"))
        {
            var pointsGlob = SqlLiteral(Path.Combine(dataDirectory, "otel_metric_points", "**", "*.parquet"));
            Console.WriteLine(
                $"overflow points (is_overflow = true): " +
                $"{ReadScalar(connection, $"SELECT count(*) FROM read_parquet({pointsGlob}, hive_partitioning = true) WHERE is_overflow;"):N0}");
        }

        if (HasParquetFiles(dataDirectory, "otel_exemplars"))
        {
            var exemplarsGlob = SqlLiteral(Path.Combine(dataDirectory, "otel_exemplars", "**", "*.parquet"));
            Console.WriteLine(
                $"exemplar rows with trace_id: " +
                $"{ReadScalar(connection, $"SELECT count(*) FROM read_parquet({exemplarsGlob}, hive_partitioning = true) WHERE trace_id IS NOT NULL;"):N0}");
        }
        else
        {
            Console.WriteLine("exemplar rows with trace_id: 0 (otel_exemplars has no Parquet files yet)");
        }

        return 0;
    }

    private static bool HasParquetFiles(string dataDirectory, string table)
    {
        var tableDirectory = Path.Combine(dataDirectory, table);
        return Directory.Exists(tableDirectory)
            && Directory.GetFiles(tableDirectory, "*.parquet", SearchOption.AllDirectories).Length > 0;
    }

    private static void ExecuteNonQuery(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static long ReadScalar(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var result = command.ExecuteScalar();
        return result is null or DBNull ? 0 : Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    private static void PrintTable(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();

        var headers = new string[reader.FieldCount];
        for (var i = 0; i < reader.FieldCount; i++)
        {
            headers[i] = reader.GetName(i);
        }

        var rows = new List<string[]>();
        while (reader.Read())
        {
            var row = new string[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
            {
                row[i] = Truncate(FormatValue(reader.IsDBNull(i) ? null : reader.GetValue(i)));
            }

            rows.Add(row);
        }

        PrintGrid(headers, rows);
    }

    private static void PrintGrid(string[] headers, List<string[]> rows)
    {
        var widths = new int[headers.Length];
        for (var i = 0; i < headers.Length; i++)
        {
            widths[i] = headers[i].Length;
        }

        foreach (var row in rows)
        {
            for (var i = 0; i < row.Length; i++)
            {
                widths[i] = Math.Max(widths[i], row[i].Length);
            }
        }

        Console.WriteLine("  " + FormatRow(headers, widths));
        Console.WriteLine("  " + string.Join("-+-", widths.Select(static width => new string('-', width))));
        foreach (var row in rows)
        {
            Console.WriteLine("  " + FormatRow(row, widths));
        }

        if (rows.Count == 0)
        {
            Console.WriteLine("  (no rows)");
        }
    }

    private static string FormatRow(string[] values, int[] widths)
    {
        var cells = new string[values.Length];
        for (var i = 0; i < values.Length; i++)
        {
            cells[i] = values[i].PadRight(widths[i]);
        }

        return string.Join(" | ", cells);
    }

    private static string Truncate(string value) =>
        value.Length <= MaxCellWidth ? value : string.Concat(value.AsSpan(0, MaxCellWidth - 3), "...");

    private static string FormatValue(object? value) => value switch
    {
        null => "NULL",
        string text => text,
        bool flag => flag ? "true" : "false",
        DateTimeOffset timestamp => timestamp.ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture),
        DateTime timestamp => timestamp.ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture),
        DateOnly date => date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        IDictionary map => FormatMap(map),
        IEnumerable sequence => "[" + string.Join(", ", sequence.Cast<object?>().Select(FormatValue)) + "]",
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "NULL",
    };

    private static string FormatMap(IDictionary map)
    {
        var entries = new List<string>();
        foreach (DictionaryEntry entry in map)
        {
            entries.Add($"{FormatValue(entry.Key)}={FormatValue(entry.Value)}");
        }

        return "{" + string.Join(", ", entries) + "}";
    }

    private static string SqlLiteral(string value) =>
        "'" + value.Replace('\\', '/').Replace("'", "''", StringComparison.Ordinal) + "'";
}
