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
            path = Path.Combine(path, string.Create(CultureInfo.InvariantCulture, $"hour={hour:00}"));
        }

        return path;
    }
}
