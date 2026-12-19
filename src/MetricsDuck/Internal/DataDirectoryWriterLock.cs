using System.Text.Json;

namespace MetricsDuck.Internal;

/// <summary>
/// Holds an exclusive OS file handle for the lifetime of a writer on a data directory.
/// The lock file is intentionally left in place after release; the handle, not the file's
/// existence, is the lock, so a crash releases the OS lock without leaving a stale blocker.
/// </summary>
internal sealed class DataDirectoryWriterLock : IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        WriteIndented = true,
    };

    private FileStream? stream;
    private int disposed;

    private DataDirectoryWriterLock(FileStream stream)
    {
        this.stream = stream;
    }

    public static DataDirectoryWriterLock Acquire(string dataDirectory)
    {
        Directory.CreateDirectory(dataDirectory);
        var lockPath = Path.Combine(dataDirectory, MetricsDuckSchema.WriterLockFileName);
        FileStream acquiredStream;
        try
        {
            acquiredStream = new FileStream(
                lockPath,
                FileMode.OpenOrCreate,
                FileAccess.ReadWrite,
                FileShare.None,
                bufferSize: 1,
                FileOptions.None);
        }
        catch (IOException ex)
        {
            throw new IOException(
                $"DataDirectory '{dataDirectory}' already has an active MetricsDuck writer (lock file '{lockPath}'). Only one writer is supported per DataDirectory.",
                ex);
        }
        catch (UnauthorizedAccessException ex)
        {
            throw new IOException($"Cannot open MetricsDuck writer lock file '{lockPath}'.", ex);
        }

        try
        {
            acquiredStream.SetLength(0);
            acquiredStream.Position = 0;
            var metadata = new LockMetadata(
                Environment.ProcessId,
                Environment.MachineName,
                DateTimeOffset.UtcNow);
            JsonSerializer.Serialize(acquiredStream, metadata, JsonOptions);
            acquiredStream.Flush();
            return new DataDirectoryWriterLock(acquiredStream);
        }
        catch
        {
            acquiredStream.Dispose();
            throw;
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        this.stream?.Dispose();
        this.stream = null;
    }

    private sealed record LockMetadata(int ProcessId, string MachineName, DateTimeOffset StartedAtUtc);
}
