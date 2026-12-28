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

    public static void Execute(DuckDBConnection connection, string sql, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var registration = RegisterCancellation(command, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        try
        {
            command.ExecuteNonQuery();
        }
        catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The DuckDB operation was canceled.", ex, cancellationToken);
        }
        catch (DuckDBException ex) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The DuckDB operation was canceled.", ex, cancellationToken);
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    public static void FlushFileToDisk(string path)
    {
        using var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite);
        stream.Flush(true);
    }

    public static long ExecuteScalarInt64(DuckDBConnection connection, string sql, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var registration = RegisterCancellation(command, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        object? result;
        try
        {
            result = command.ExecuteScalar();
        }
        catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The DuckDB operation was canceled.", ex, cancellationToken);
        }
        catch (DuckDBException ex) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The DuckDB operation was canceled.", ex, cancellationToken);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return result is null or DBNull ? 0 : Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    public static List<string> DescribeColumns(DuckDBConnection connection, string sql, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var registration = RegisterCancellation(command, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();

        var columns = new List<string>();
        try
        {
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                columns.Add(string.Create(
                    System.Globalization.CultureInfo.InvariantCulture,
                    $"{reader.GetString(0)}:{reader.GetString(1)}"));
            }
        }
        catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The DuckDB operation was canceled.", ex, cancellationToken);
        }
        catch (DuckDBException ex) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The DuckDB operation was canceled.", ex, cancellationToken);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return columns;
    }

    private static CancellationTokenRegistration RegisterCancellation(DuckDBCommand command, CancellationToken cancellationToken)
    {
        if (!cancellationToken.CanBeCanceled)
        {
            return default;
        }

        return cancellationToken.Register(
            static state =>
            {
                try
                {
                    ((DuckDBCommand)state!).Cancel();
                }
                catch
                {
                    // Interrupt is best-effort if the native command has already completed or been disposed.
                }
            },
            command);
    }
}
