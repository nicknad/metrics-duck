using System.Globalization;

namespace MetricsDuck.Internal;

internal static class ParquetPaths
{
    public static string TableDirectory(string dataDirectory, MetricTable table)
        => Path.Combine(dataDirectory, table.ToDirectoryName());

    public static string PartitionDirectory(string dataDirectory, PartitionKey partition)
    {
        var path = Path.Combine(
            TableDirectory(dataDirectory, partition.Table),
            string.Create(CultureInfo.InvariantCulture, $"date={partition.Date:yyyy-MM-dd}"));

        if (partition.Hour is { } hour)
        {
            // Unpadded 0..23 keeps DuckDB's Hive type inference consistently BIGINT for the hour column.
            path = Path.Combine(path, string.Create(CultureInfo.InvariantCulture, $"hour={hour}"));
        }

        return path;
    }
}
