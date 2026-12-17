using System.Globalization;
using DuckDB.NET.Data;

namespace MetricsDuck.Internal;

internal static class DuckDbSql
{
    public static string Quote(string value) => "'" + value.Replace("'", "''", StringComparison.Ordinal) + "'";

    public static string PathLiteral(string path) => Quote(Path.GetFullPath(path).Replace('\\', '/'));

    public static string TimestampLiteral(DateTimeOffset value)
    {
        var utc = value.ToUniversalTime().UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
        return $"TIMESTAMPTZ '{utc}+00'";
    }

    public static void Execute(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    public static long ExecuteScalarInt64(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var result = command.ExecuteScalar();
        return result is null or DBNull ? 0 : Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }
}
