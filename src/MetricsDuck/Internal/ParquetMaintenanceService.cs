using System.Globalization;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MetricsDuck.Internal;

/// <summary>
/// Out-of-band maintenance for the cold Parquet tables: crash recovery for interrupted compactions,
/// compaction of completed small fragments, and retention cleanup by whole partition directory.
/// Only short file-namespace operations hold <see cref="DuckDbMetricStore.FileGate"/>; DuckDB rewrites
/// and verification of compacted groups run outside it so exports are not blocked by compaction I/O.
/// </summary>
internal sealed class ParquetMaintenanceService : IDisposable
{
    private const int MaxCompactionSourceFiles = 128;
    private const string RetiredSuffix = ".retired";
    private const string TrashDirectoryName = ".trash";
    private const string CompactedFilePrefix = "compact-";

    private readonly DuckDbMetricExporterOptions options;
    private readonly string dataDirectory;
    private readonly object fileGate;
    private readonly ILogger logger;
#pragma warning disable MA0158 // Monitor object locks are used so Coyote can rewrite maintenance lifecycle locks cooperatively during validation.
    private readonly object lifecycleGate = new();
    private readonly object passGate = new();
#pragma warning restore MA0158
    private CancellationTokenSource? loopCancellation;
    private Task? loopTask;
    private bool started;
    private bool stopRequested;
    private Exception? lastError;

    public ParquetMaintenanceService(DuckDbMetricExporterOptions options, object fileGate, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(fileGate);
        options.Validate();

        this.options = options;
        this.dataDirectory = Path.GetFullPath(options.DataDirectory);
        this.fileGate = fileGate;
        this.logger = logger ?? NullLogger.Instance;
    }

    internal Exception? LastError => Volatile.Read(ref this.lastError);

    public void Start()
    {
        lock (this.lifecycleGate)
        {
            if (this.started || this.stopRequested)
            {
                return;
            }

            this.started = true;
        }

        // Cheap startup pass: recover interrupted compactions and remove expired partitions immediately.
        this.SafeRun(this.RunStartupCleanup);

        if (!this.options.EnableBackgroundMaintenance)
        {
            return;
        }

        lock (this.lifecycleGate)
        {
            if (this.stopRequested)
            {
                return;
            }

            var cancellation = new CancellationTokenSource();
#pragma warning disable IDISP003 // Start creates the single loop CTS; DisposeCompletedLoopLocked disposes it after the loop task stops.
            this.loopCancellation = cancellation;
#pragma warning restore IDISP003
            this.loopTask = Task.Run(() => this.LoopAsync(cancellation.Token), CancellationToken.None);
        }
    }

    public MaintenanceReport RunOnce(DateTimeOffset now)
    {
        return this.RunOnce(now, CancellationToken.None);
    }

    internal MaintenanceReport RunOnce(DateTimeOffset now, CancellationToken cancellationToken)
    {
        lock (this.passGate)
        {
            var utcNow = now.ToUniversalTime();
            var report = new MaintenanceReport();
            if (cancellationToken.IsCancellationRequested)
            {
                return report;
            }

            lock (this.fileGate)
            {
                this.EnforceRetentionLocked(utcNow, report, cancellationToken);
                if (!cancellationToken.IsCancellationRequested)
                {
                    this.RecoverOrphansLocked(report);
                }
            }

            if (!cancellationToken.IsCancellationRequested)
            {
                // Compaction performs its DuckDB reads/rewrites outside fileGate.
                this.CompactAll(utcNow, report, cancellationToken);
            }

            return report;
        }
    }

    /// <summary>
    /// Requests background maintenance to stop without waiting for an in-flight compaction group.
    /// </summary>
    public void RequestStop()
    {
        lock (this.lifecycleGate)
        {
            this.stopRequested = true;
            try
            {
                this.loopCancellation?.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    /// <summary>
    /// Waits at most <paramref name="timeoutMilliseconds"/> for the background maintenance task to stop.
    /// </summary>
    public bool WaitForStop(int timeoutMilliseconds)
    {
        Task? task;
        lock (this.lifecycleGate)
        {
            task = this.loopTask;
            if (task is null)
            {
                this.DisposeCompletedLoopLocked();
                return true;
            }

            if (task.IsCompleted)
            {
                this.DisposeCompletedLoopLocked();
                return true;
            }
        }

        bool completed;
        try
        {
            completed = task.Wait(timeoutMilliseconds);
        }
        catch (AggregateException)
        {
            // The loop catches its own failures; a faulted task has stopped.
            completed = true;
        }

        if (completed)
        {
            lock (this.lifecycleGate)
            {
                if (ReferenceEquals(this.loopTask, task))
                {
                    this.DisposeCompletedLoopLocked();
                }
            }
        }

        return completed;
    }

    public void Dispose()
    {
        this.RequestStop();
        try
        {
            _ = this.WaitForStop(Timeout.Infinite);
        }
        catch (Exception ex)
        {
            this.lastError = ex;
        }
    }

    private void RunStartupCleanup()
    {
        lock (this.passGate)
        {
            var report = new MaintenanceReport();
            lock (this.fileGate)
            {
                this.EnforceRetentionLocked(DateTimeOffset.UtcNow, report, CancellationToken.None);
                this.RecoverOrphansLocked(report);
            }
        }
    }

    private void DisposeCompletedLoopLocked()
    {
        this.loopTask = null;
        this.loopCancellation?.Dispose();
        this.loopCancellation = null;
    }

    private async Task LoopAsync(CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(this.options.CompactionInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).AsTask().ConfigureAwait(false))
            {
                this.SafeRun(() => this.RunOnce(DateTimeOffset.UtcNow, cancellationToken));
            }
        }
        catch (OperationCanceledException)
        {
            // Expected during shutdown.
        }
    }

    private void SafeRun(Action action)
    {
        try
        {
            action();
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            // Maintenance is best-effort and must never take down the host loop.
            this.lastError = ex;
            this.logger.LogError(ex, "MetricsDuck background maintenance failed.");
        }
    }

    private void EnforceRetentionLocked(DateTimeOffset now, MaintenanceReport report, CancellationToken cancellationToken)
    {
        var cutoffDate = DateOnly.FromDateTime(now.UtcDateTime.Subtract(this.options.RetentionPeriod));

        foreach (var table in MetricTableNames.All())
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            var tableDirectory = ParquetPaths.TableDirectory(this.dataDirectory, table);
            if (!Directory.Exists(tableDirectory))
            {
                continue;
            }

            IEnumerable<string> dateDirectories;
            try
            {
                dateDirectories = Directory.EnumerateDirectories(tableDirectory, "date=*", SearchOption.TopDirectoryOnly).ToArray();
            }
            catch (IOException)
            {
                continue;
            }
            catch (UnauthorizedAccessException)
            {
                continue;
            }

            foreach (var dateDirectory in dateDirectories)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                var name = Path.GetFileName(dateDirectory);
                if (name.Length != "date=yyyy-MM-dd".Length ||
                    !DateOnly.TryParseExact(name.AsSpan("date=".Length), "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var date))
                {
                    continue;
                }

                if (date >= cutoffDate)
                {
                    continue;
                }

                try
                {
                    // Retention removes whole partition directories; it never rewrites Parquet files.
                    Directory.Delete(dateDirectory, recursive: true);
                    report.RemovedPartitions++;
                }
                catch (DirectoryNotFoundException)
                {
                }
                catch (IOException)
                {
                    // A reader may still hold a file open; the next maintenance pass retries.
                }
                catch (UnauthorizedAccessException)
                {
                }
            }
        }
    }

    private void RecoverOrphansLocked(MaintenanceReport report)
    {
        foreach (var table in MetricTableNames.All())
        {
            var tableDirectory = ParquetPaths.TableDirectory(this.dataDirectory, table);
            if (!Directory.Exists(tableDirectory))
            {
                continue;
            }

            // Clean unpublished compaction/flush temp files left behind by a crash.
            try
            {
                foreach (var tempFile in Directory.EnumerateFiles(tableDirectory, "*.parquet.tmp", SearchOption.AllDirectories).ToArray())
                {
                    TryDeleteFile(tempFile);
                }
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }

            string[] trashRoots;
            try
            {
                trashRoots = Directory.EnumerateDirectories(tableDirectory, TrashDirectoryName, SearchOption.AllDirectories).ToArray();
            }
            catch (IOException)
            {
                continue;
            }
            catch (UnauthorizedAccessException)
            {
                continue;
            }

            foreach (var trashRoot in trashRoots)
            {
                this.RecoverTrashRoot(trashRoot, report);
            }
        }
    }

    private void RecoverTrashRoot(string trashRoot, MaintenanceReport report)
    {
        var partitionDirectory = Directory.GetParent(trashRoot)?.FullName;
        if (partitionDirectory is null)
        {
            return;
        }

        string[] groupDirectories;
        try
        {
            groupDirectories = Directory.EnumerateDirectories(trashRoot, "*", SearchOption.TopDirectoryOnly).ToArray();
        }
        catch (IOException)
        {
            return;
        }
        catch (UnauthorizedAccessException)
        {
            return;
        }

        foreach (var groupDirectory in groupDirectories)
        {
            var id = Path.GetFileName(groupDirectory);
            var publishedPath = Path.Combine(partitionDirectory, $"compact-{id}.parquet");

            if (File.Exists(publishedPath))
            {
                // The compacted file was published before the crash; the retired sources are garbage.
                TryDeleteDirectory(groupDirectory);
                continue;
            }

            // The compacted file was never published; restore every retired source fragment.
            try
            {
                foreach (var retiredFile in Directory.EnumerateFiles(groupDirectory, "*" + RetiredSuffix, SearchOption.TopDirectoryOnly).ToArray())
                {
                    var retiredName = Path.GetFileName(retiredFile);
                    var originalName = retiredName[..^RetiredSuffix.Length];
                    var originalPath = Path.Combine(partitionDirectory, originalName);

                    if (File.Exists(originalPath))
                    {
                        TryDeleteFile(retiredFile);
                        continue;
                    }

                    File.Move(retiredFile, originalPath);
                    report.RestoredFragments++;
                }

                TryDeleteDirectory(groupDirectory);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        try
        {
            if (Directory.Exists(trashRoot) && !Directory.EnumerateFileSystemEntries(trashRoot).Any())
            {
                Directory.Delete(trashRoot);
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }

    private void CompactAll(DateTimeOffset now, MaintenanceReport report, CancellationToken cancellationToken)
    {
        foreach (var table in MetricTableNames.All())
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            var tableDirectory = ParquetPaths.TableDirectory(this.dataDirectory, table);
            if (!Directory.Exists(tableDirectory))
            {
                continue;
            }

            var byPartition = new Dictionary<string, List<FileInfo>>(StringComparer.OrdinalIgnoreCase);
            foreach (var file in EnumerateParquetFiles(tableDirectory))
            {
                try
                {
                    var info = new FileInfo(file);
                    if (!info.Exists)
                    {
                        continue;
                    }

                    var directory = info.DirectoryName!;
                    if (!byPartition.TryGetValue(directory, out var files))
                    {
                        files = [];
                        byPartition[directory] = files;
                    }

                    files.Add(info);
                }
                catch (IOException)
                {
                }
                catch (UnauthorizedAccessException)
                {
                }
            }

            foreach (var (partitionDirectory, files) in byPartition)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                this.CompactPartition(partitionDirectory, files, now, report, cancellationToken);
            }
        }
    }

    private void CompactPartition(
        string partitionDirectory,
        List<FileInfo> files,
        DateTimeOffset now,
        MaintenanceReport report,
        CancellationToken cancellationToken)
    {
        var utcNow = now.UtcDateTime;
        var targetBytes = this.options.CompactionTargetFileBytes;
        var minAge = this.options.CompactionMinAge;

        // Only completed, small fragments are candidates. Files already at or above the target are left alone.
        var candidates = new List<FileInfo>();
        foreach (var file in files)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            // A compacted output is already consolidated. Re-merging it with every new fragment
            // would repeatedly rewrite the accumulated partition history on each maintenance pass.
            if (file.Name.StartsWith(CompactedFilePrefix, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            try
            {
                file.Refresh();
                if (!file.Exists || file.Length == 0 || file.Length >= targetBytes)
                {
                    continue;
                }

                var age = utcNow - file.LastWriteTimeUtc;
                if (age < minAge)
                {
                    continue;
                }

                candidates.Add(file);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        if (candidates.Count < 2)
        {
            return;
        }

        candidates.Sort(static (left, right) =>
        {
            var created = left.LastWriteTimeUtc.CompareTo(right.LastWriteTimeUtc);
            return created != 0 ? created : StringComparer.Ordinal.Compare(left.Name, right.Name);
        });

        var groups = new List<List<FileInfo>>();
        var current = new List<FileInfo>();
        long currentBytes = 0;

        foreach (var file in candidates)
        {
            var reachedSourceLimit = current.Count >= MaxCompactionSourceFiles;
            var wouldExceedTarget = current.Count >= 2 && currentBytes + file.Length > targetBytes;

            if (current.Count > 0 && (reachedSourceLimit || wouldExceedTarget))
            {
                if (current.Count >= 2)
                {
                    groups.Add(current);
                }

                current = [];
                currentBytes = 0;
            }

            current.Add(file);
            currentBytes += file.Length;
        }

        if (current.Count >= 2)
        {
            groups.Add(current);
        }

        foreach (var group in groups)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            if (this.TryCompactGroup(partitionDirectory, group, cancellationToken))
            {
                report.CompactedGroups++;
            }
        }
    }

    private bool TryCompactGroup(
        string partitionDirectory,
        List<FileInfo> group,
        CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return false;
        }

        lock (this.fileGate)
        {
            if (cancellationToken.IsCancellationRequested || !SourcesUnchanged(group))
            {
                return false;
            }
        }

        var now = DateTimeOffset.UtcNow;
        var id = $"{now:yyyyMMddTHHmmssfffffffZ}-{Guid.NewGuid():N}";
        var finalPath = Path.Combine(partitionDirectory, $"compact-{id}.parquet");
        var tempPath = Path.Combine(partitionDirectory, $".compact-{id}.parquet.tmp");
        var trashRoot = Path.Combine(partitionDirectory, TrashDirectoryName);
        var groupTrashDirectory = Path.Combine(trashRoot, id);

        try
        {
            var sourceList = "[" + string.Join(", ", group.Select(f => DuckDbSql.PathLiteral(f.FullName))) + "]";

            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();

            if (cancellationToken.IsCancellationRequested)
            {
                return false;
            }

            var expectedRows = DuckDbSql.ExecuteScalarInt64(
                connection,
                $"SELECT COUNT(*) FROM read_parquet({sourceList}, union_by_name = true);",
                cancellationToken);

            if (expectedRows <= 0 || cancellationToken.IsCancellationRequested)
            {
                return false;
            }

            // The DuckDB read, rewrite, and verification run outside fileGate so exports can flush.
            DuckDbSql.Execute(
                connection,
                $"COPY (SELECT * FROM read_parquet({sourceList}, union_by_name = true)) TO {DuckDbSql.PathLiteral(tempPath)} (FORMAT PARQUET, COMPRESSION ZSTD);",
                cancellationToken);

            if (cancellationToken.IsCancellationRequested)
            {
                TryDeleteFile(tempPath);
                return false;
            }

            var actualRows = DuckDbSql.ExecuteScalarInt64(
                connection,
                $"SELECT COUNT(*) FROM read_parquet({DuckDbSql.PathLiteral(tempPath)});",
                cancellationToken);

            if (actualRows <= 0 || actualRows != expectedRows)
            {
                TryDeleteFile(tempPath);
                return false;
            }

            lock (this.fileGate)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    TryDeleteFile(tempPath);
                    return false;
                }

                // Once retirement starts, finish publication so readers never lose the group.
                return PublishCompactedFileLocked(group, finalPath, tempPath, trashRoot, groupTrashDirectory);
            }
        }
        catch (OperationCanceledException)
        {
            // Shutdown requested during the DuckDB count/COPY/verification. Leave sources untouched
            // and remove the unpublished temp file.
            TryDeleteFile(tempPath);
            return false;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or DuckDBException or InvalidOperationException)
        {
            this.lastError = ex;
            TryDeleteFile(tempPath);
            return false;
        }
    }

    private static bool SourcesUnchanged(List<FileInfo> group)
    {
        foreach (var file in group)
        {
            try
            {
                var current = new FileInfo(file.FullName);
                if (!current.Exists ||
                    current.Length != file.Length ||
                    current.LastWriteTimeUtc != file.LastWriteTimeUtc)
                {
                    return false;
                }
            }
            catch (IOException)
            {
                return false;
            }
            catch (UnauthorizedAccessException)
            {
                return false;
            }
        }

        return true;
    }

    private static bool PublishCompactedFileLocked(
        List<FileInfo> group,
        string finalPath,
        string tempPath,
        string trashRoot,
        string groupTrashDirectory)
    {
        Directory.CreateDirectory(groupTrashDirectory);
        var retired = new List<FileInfo>(group.Count);
        try
        {
            foreach (var file in group)
            {
                var retiredPath = Path.Combine(groupTrashDirectory, file.Name + RetiredSuffix);
                File.Move(file.FullName, retiredPath);
                retired.Add(file);
            }
        }
        catch (IOException)
        {
            RestoreRetired(retired, groupTrashDirectory);
            TryDeleteEmptyDirectory(groupTrashDirectory);
            TryDeleteFile(tempPath);
            return false;
        }
        catch (UnauthorizedAccessException)
        {
            RestoreRetired(retired, groupTrashDirectory);
            TryDeleteEmptyDirectory(groupTrashDirectory);
            TryDeleteFile(tempPath);
            return false;
        }

        try
        {
            // All sources are now outside the *.parquet glob; publishing is a single rename.
            File.Move(tempPath, finalPath);
        }
        catch (IOException)
        {
            RestoreRetired(group, groupTrashDirectory);
            TryDeleteEmptyDirectory(groupTrashDirectory);
            TryDeleteFile(tempPath);
            return false;
        }
        catch (UnauthorizedAccessException)
        {
            RestoreRetired(group, groupTrashDirectory);
            TryDeleteEmptyDirectory(groupTrashDirectory);
            TryDeleteFile(tempPath);
            return false;
        }

        // Sources are no longer visible to readers. Deleting retired copies is cleanup only;
        // if it fails, recovery removes them on the next pass because the compacted file exists.
        TryDeleteDirectory(groupTrashDirectory);
        TryDeleteEmptyDirectory(trashRoot);
        return true;
    }

    private static void RestoreRetired(List<FileInfo> files, string groupTrashDirectory)
    {
        foreach (var file in files)
        {
            try
            {
                var retiredPath = Path.Combine(groupTrashDirectory, file.Name + RetiredSuffix);
                if (File.Exists(retiredPath) && !File.Exists(file.FullName))
                {
                    File.Move(retiredPath, file.FullName);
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

    private static IEnumerable<string> EnumerateParquetFiles(string root)
    {
        var pending = new Stack<string>();
        pending.Push(root);

        while (pending.Count > 0)
        {
            var directory = pending.Pop();

            IEnumerable<string> files;
            try
            {
                files = Directory.EnumerateFiles(directory, "*", SearchOption.TopDirectoryOnly).ToArray();
            }
            catch (IOException)
            {
                continue;
            }
            catch (UnauthorizedAccessException)
            {
                continue;
            }

            foreach (var file in files)
            {
                var name = Path.GetFileName(file);
                if (!name.StartsWith('.') && string.Equals(Path.GetExtension(name), ".parquet", StringComparison.OrdinalIgnoreCase))
                {
                    yield return file;
                }
            }

            string[] subdirectories;
            try
            {
                subdirectories = Directory.EnumerateDirectories(directory, "*", SearchOption.TopDirectoryOnly).ToArray();
            }
            catch (IOException)
            {
                continue;
            }
            catch (UnauthorizedAccessException)
            {
                continue;
            }

            foreach (var subdirectory in subdirectories)
            {
                if (!Path.GetFileName(subdirectory).StartsWith('.'))
                {
                    pending.Push(subdirectory);
                }
            }
        }
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }

    private static void TryDeleteEmptyDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path) && !Directory.EnumerateFileSystemEntries(path).Any())
            {
                Directory.Delete(path);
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
