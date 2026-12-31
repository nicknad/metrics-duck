using System.Collections.Concurrent;
using System.Diagnostics.Tracing;
using DuckDB.NET.Data;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

namespace MetricsDuck.Tests;

internal sealed record CapturedEvent(string Name, IReadOnlyDictionary<string, object?> Payload);

internal sealed class RecordingEventListener : EventListener
{
    private readonly ConcurrentQueue<CapturedEvent> events = new();

    public RecordingEventListener()
    {
        this.EnableEvents(MetricsDuck.Internal.MetricsDuckEventSource.Log, EventLevel.Warning, EventKeywords.All);
    }

    public IReadOnlyList<CapturedEvent> Events => this.events.ToArray();

    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        if (eventData.EventName is null || eventData.PayloadNames is null || eventData.Payload is null)
        {
            return;
        }

        var payload = new Dictionary<string, object?>(StringComparer.Ordinal);
        for (var i = 0; i < eventData.PayloadNames.Count && i < eventData.Payload.Count; i++)
        {
            payload[eventData.PayloadNames[i]] = eventData.Payload[i];
        }

        this.events.Enqueue(new CapturedEvent(eventData.EventName, payload));
    }
}

// The MetricsDuck EventSource is process-wide, so tests asserting on its events must not run
// in parallel with any other test that can emit events into the same source.
[CollectionDefinition("MetricsDuckEventSource", DisableParallelization = true)]
public sealed class MetricsDuckEventSourceCollection
{
}

internal sealed class TempDirectory : IDisposable
{
    public TempDirectory()
    {
        this.Path = System.IO.Path.Combine(
            System.IO.Path.GetTempPath(),
            "metrics-duck-tests",
            Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(this.Path);
    }

    public string Path { get; }

    public void Dispose()
    {
        for (var attempt = 0; attempt < 3; attempt++)
        {
            try
            {
                if (Directory.Exists(this.Path))
                {
                    Directory.Delete(this.Path, recursive: true);
                }

                return;
            }
            catch (IOException)
            {
                Thread.Sleep(50);
            }
            catch (UnauthorizedAccessException)
            {
                Thread.Sleep(50);
            }
        }
    }
}

internal static class TestDb
{
    public const string PointsDirectory = MetricsDuckSchema.Tables.MetricPoints;
    public const string HistogramsDirectory = MetricsDuckSchema.Tables.Histograms;
    public const string ExemplarsDirectory = MetricsDuckSchema.Tables.Exemplars;

    public static void WriteSchemaMarker(string dataDirectory)
    {
        File.WriteAllText(
            Path.Combine(dataDirectory, MetricsDuckSchema.SchemaFileName),
            """{"schema_version": 1}""");
    }

    public static DuckDBConnection OpenInMemory()
    {
        var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        return connection;
    }

    public static DuckDBConnection OpenFile(string path)
    {
        var connection = new DuckDBConnection($"Data Source={path}");
        connection.Open();
        return connection;
    }

    public static string Glob(string dataDirectory, string tableDirectory)
    {
        return $"{dataDirectory.Replace('\\', '/')}/{tableDirectory}/**/*.parquet";
    }

    public static string ParquetScan(string dataDirectory, string tableDirectory, bool hivePartitioning = true)
    {
        return $"read_parquet('{Glob(dataDirectory, tableDirectory)}', hive_partitioning = {(hivePartitioning ? "true" : "false")})";
    }

    public static void Execute(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    public static object? Scalar(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var result = command.ExecuteScalar();
        return result is DBNull ? null : result;
    }

    public static long ScalarLong(DuckDBConnection connection, string sql)
    {
        return ToInt64(Scalar(connection, sql));
    }

    public static long ToInt64(object? value)
    {
        return value switch
        {
            null or DBNull => 0,
            Int128 int128 => (long)int128,
            UInt128 uint128 => (long)uint128,
            System.Numerics.BigInteger bigInteger => (long)bigInteger,
            IConvertible convertible => convertible.ToInt64(System.Globalization.CultureInfo.InvariantCulture),
            _ => throw new InvalidCastException($"Cannot convert {value.GetType()} to Int64."),
        };
    }

    public static double ToDouble(object? value)
    {
        return value switch
        {
            null or DBNull => 0,
            Int128 int128 => (double)int128,
            UInt128 uint128 => (double)uint128,
            System.Numerics.BigInteger bigInteger => (double)bigInteger,
            IConvertible convertible => convertible.ToDouble(System.Globalization.CultureInfo.InvariantCulture),
            _ => throw new InvalidCastException($"Cannot convert {value.GetType()} to Double."),
        };
    }

    public static List<object?[]> Query(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var rows = new List<object?[]>();
        while (reader.Read())
        {
            var row = new object?[reader.FieldCount];
            for (var i = 0; i < row.Length; i++)
            {
                var value = reader.GetValue(i);
                row[i] = value is DBNull ? null : value;
            }

            rows.Add(row);
        }

        return rows;
    }

    public static List<(string Name, string Type)> Describe(DuckDBConnection connection, string sql)
    {
        var rows = Query(connection, "DESCRIBE " + sql);
        return rows.Select(r => (Convert.ToString(r[0], System.Globalization.CultureInfo.InvariantCulture)!, Convert.ToString(r[1], System.Globalization.CultureInfo.InvariantCulture)!)).ToList();
    }

    public static int CountParquetFiles(string dataDirectory, string tableDirectory)
    {
        var tablePath = System.IO.Path.Combine(dataDirectory, tableDirectory);
        if (!Directory.Exists(tablePath))
        {
            return 0;
        }

        var count = 0;
        foreach (var file in Directory.EnumerateFiles(tablePath, "*", SearchOption.AllDirectories))
        {
            var relative = System.IO.Path.GetRelativePath(tablePath, file);
            if (relative.Split(System.IO.Path.DirectorySeparatorChar, System.IO.Path.AltDirectorySeparatorChar).Any(part => part.StartsWith('.')))
            {
                continue;
            }

            if (string.Equals(System.IO.Path.GetExtension(file), ".parquet", StringComparison.OrdinalIgnoreCase))
            {
                count++;
            }
        }

        return count;
    }
}

internal static class TestProvider
{
    public static string NewMeterName(string suffix) => $"MetricsDuck.Tests.{suffix}.{Guid.NewGuid():N}";

    public static MeterProvider Build(
        string meterName,
        MetricReader reader,
        Action<MeterProviderBuilder>? configure = null,
        string serviceName = "metrics-duck-tests",
        string serviceInstanceId = "test-instance")
    {
        var builder = Sdk.CreateMeterProviderBuilder()
            .AddMeter(meterName)
            .ConfigureResource(resource => resource.AddService(serviceName, serviceInstanceId: serviceInstanceId))
            .AddReader(reader);

        configure?.Invoke(builder);
        return builder.Build();
    }

    public static PeriodicExportingMetricReader LongIntervalReader(
        DuckDbMetricExporter exporter,
        MetricReaderTemporalityPreference temporality = MetricReaderTemporalityPreference.Cumulative,
        int intervalMilliseconds = 3_600_000)
    {
        var reader = new PeriodicExportingMetricReader(exporter, intervalMilliseconds, 30_000)
        {
            TemporalityPreference = temporality,
        };
        return reader;
    }
}
