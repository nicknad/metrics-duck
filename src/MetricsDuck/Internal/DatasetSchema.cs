using System.Text.Json;

namespace MetricsDuck.Internal;

internal static class DatasetSchema
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        WriteIndented = true,
    };

    public static void EnsureVersion(string dataDirectory)
    {
        var markerPath = Path.Combine(dataDirectory, MetricsDuckSchema.SchemaFileName);
        if (File.Exists(markerPath))
        {
            Marker? marker;
            try
            {
                using var stream = File.OpenRead(markerPath);
                marker = JsonSerializer.Deserialize<Marker>(stream, JsonOptions);
            }
            catch (JsonException ex)
            {
                throw new InvalidDataException($"Dataset schema marker '{markerPath}' is not valid JSON.", ex);
            }

            if (marker is null || marker.SchemaVersion <= 0)
            {
                throw new InvalidDataException($"Dataset schema marker '{markerPath}' must contain a positive schema_version.");
            }

            if (marker.SchemaVersion != MetricsDuckSchema.SchemaVersion)
            {
                throw new NotSupportedException(
                    $"Dataset schema version {marker.SchemaVersion} at '{markerPath}' is not supported; this build supports version {MetricsDuckSchema.SchemaVersion}.");
            }

            return;
        }

        if (HasExistingData(dataDirectory))
        {
            throw new InvalidDataException(
                $"DataDirectory '{dataDirectory}' contains existing table data but has no '{MetricsDuckSchema.SchemaFileName}' schema marker. Unmarked legacy datasets are not supported; migrate or remove the existing data, or create the marker with schema_version {MetricsDuckSchema.SchemaVersion} only if the data already conforms to the current schema.");
        }

        var tempPath = Path.Combine(
            dataDirectory,
            string.Create(
                System.Globalization.CultureInfo.InvariantCulture,
                $".{MetricsDuckSchema.SchemaFileName}.{Guid.NewGuid():N}.tmp"));
        try
        {
            using (var stream = File.Create(tempPath))
            {
                JsonSerializer.Serialize(stream, new Marker(MetricsDuckSchema.SchemaVersion), JsonOptions);
            }

            File.Move(tempPath, markerPath);
        }
        finally
        {
            try
            {
                if (File.Exists(tempPath))
                {
                    File.Delete(tempPath);
                }
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }

    private static bool HasExistingData(string dataDirectory)
    {
        foreach (var table in MetricTableNames.All())
        {
            var tableDirectory = ParquetPaths.TableDirectory(dataDirectory, table);
            if (!Directory.Exists(tableDirectory))
            {
                continue;
            }

            try
            {
                if (Directory.EnumerateFiles(tableDirectory, "*", SearchOption.AllDirectories).Any())
                {
                    return true;
                }
            }
            catch (IOException)
            {
                return true;
            }
            catch (UnauthorizedAccessException)
            {
                return true;
            }
        }

        return false;
    }

    private sealed record Marker(int SchemaVersion);
}
