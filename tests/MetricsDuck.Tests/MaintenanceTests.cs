using System.Diagnostics.Metrics;
using System.Globalization;
using MetricsDuck;
using MetricsDuck.Internal;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

public sealed class MaintenanceTests
{
    [Fact]
    public void RunOnce_RetentionRemovesOnlyExpiredValidDatePartitions()
    {
        using var temp = new TempDirectory();
        var now = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            RetentionPeriod = TimeSpan.FromDays(14),
            EnableBackgroundMaintenance = false,
        };

        var expiredDate = new DateOnly(2026, 11, 27); // older than 2026-12-03 cutoff
        var boundaryDate = new DateOnly(2026, 12, 3); // exactly at the cutoff date: kept for the whole day
        var recentDate = new DateOnly(2026, 12, 12);

        var expiredPoints = CreatePartitionDir(temp.Path, TestDb.PointsDirectory, expiredDate, "hour=0");
        File.WriteAllText(Path.Combine(expiredPoints, "part-a.parquet"), "dummy");
        var boundaryPoints = CreatePartitionDir(temp.Path, TestDb.PointsDirectory, boundaryDate);
        File.WriteAllText(Path.Combine(boundaryPoints, "part-a.parquet"), "dummy");
        var recentPoints = CreatePartitionDir(temp.Path, TestDb.PointsDirectory, recentDate);
        File.WriteAllText(Path.Combine(recentPoints, "part-a.parquet"), "dummy");

        var expiredHistograms = CreatePartitionDir(temp.Path, TestDb.HistogramsDirectory, expiredDate);
        File.WriteAllText(Path.Combine(expiredHistograms, "part-a.parquet"), "dummy");
        var expiredExemplars = CreatePartitionDir(temp.Path, TestDb.ExemplarsDirectory, expiredDate);
        File.WriteAllText(Path.Combine(expiredExemplars, "part-a.parquet"), "dummy");

        var invalidDateDir = Path.Combine(temp.Path, TestDb.PointsDirectory, "date=not-a-date");
        Directory.CreateDirectory(invalidDateDir);
        File.WriteAllText(Path.Combine(invalidDateDir, "keep.txt"), "keep");

        using var service = new ParquetMaintenanceService(options, new object());
        var report = service.RunOnce(now);

        Assert.Equal(3, report.RemovedPartitions);
        Assert.False(Directory.Exists(expiredPoints));
        Assert.False(Directory.Exists(expiredHistograms));
        Assert.False(Directory.Exists(expiredExemplars));
        Assert.True(Directory.Exists(boundaryPoints));
        Assert.True(Directory.Exists(recentPoints));
        Assert.True(Directory.Exists(invalidDateDir));
    }

    [Fact]
    public void ExporterStartup_EnforcesRetentionImmediately()
    {
        using var temp = new TempDirectory();
        TestDb.WriteSchemaMarker(temp.Path);
        var today = DateOnly.FromDateTime(DateTime.UtcNow);
        var expiredPoints = CreatePartitionDir(temp.Path, TestDb.PointsDirectory, today.AddDays(-20));
        File.WriteAllText(Path.Combine(expiredPoints, "part-old.parquet"), "dummy");
        var recentPoints = CreatePartitionDir(temp.Path, TestDb.PointsDirectory, today.AddDays(-5));
        File.WriteAllText(Path.Combine(recentPoints, "part-recent.parquet"), "dummy");

        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            RetentionPeriod = TimeSpan.FromDays(14),
            EnableBackgroundMaintenance = false,
        };

        using (new DuckDbMetricExporter(options))
        {
            Assert.False(Directory.Exists(expiredPoints));
            Assert.True(Directory.Exists(recentPoints));
        }
    }

    [Fact]
    public void ExporterStartup_WithExemplarsDisabled_StillMaintainsExistingExemplarPartitions()
    {
        using var temp = new TempDirectory();
        TestDb.WriteSchemaMarker(temp.Path);
        var today = DateOnly.FromDateTime(DateTime.UtcNow);
        var expiredExemplars = CreatePartitionDir(temp.Path, TestDb.ExemplarsDirectory, today.AddDays(-20));
        File.WriteAllText(Path.Combine(expiredExemplars, "part-old.parquet"), "dummy");
        var recentExemplars = CreatePartitionDir(temp.Path, TestDb.ExemplarsDirectory, today.AddDays(-1));
        var orphanTemp = Path.Combine(recentExemplars, ".part-orphan.parquet.tmp");
        File.WriteAllText(orphanTemp, "dummy");
        var recentExemplarFile = Path.Combine(recentExemplars, "part-keep.parquet");
        File.WriteAllText(recentExemplarFile, "dummy");

        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            RetentionPeriod = TimeSpan.FromDays(14),
            IncludeExemplars = false,
            EnableBackgroundMaintenance = false,
        };

        using (new DuckDbMetricExporter(options))
        {
            Assert.False(Directory.Exists(expiredExemplars));
            Assert.True(Directory.Exists(recentExemplars));
            Assert.False(File.Exists(orphanTemp));
            Assert.True(File.Exists(recentExemplarFile));
        }
    }

    [Fact]
    public async Task Compaction_CombinesAgedSmallFragments_VerifiesRowsAndPreservesHiveReads()
    {
        using var temp = new TempDirectory();
        var meterName = TestProvider.NewMeterName("compaction");
        await WriteDeltaFragmentsAsync(temp.Path, meterName, 3);

        Assert.Equal(3, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var options = CompactionOptions(temp.Path);
        using var service = new ParquetMaintenanceService(options, new object());

        // Fragments are brand new, so the 10 minute minimum age protects them.
        var first = service.RunOnce(DateTimeOffset.UtcNow);
        Assert.Equal(0, first.CompactedGroups);
        Assert.Equal(3, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var oldTimestamp = DateTime.UtcNow.AddMinutes(-30);
        foreach (var file in EnumerateTableFiles(temp.Path, TestDb.PointsDirectory))
        {
            File.SetLastWriteTimeUtc(file, oldTimestamp);
        }

        var second = service.RunOnce(DateTimeOffset.UtcNow);
        Assert.Equal(1, second.CompactedGroups);
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var compactedFile = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory).Single();
        Assert.StartsWith("compact-", Path.GetFileName(compactedFile));
        Assert.Empty(Directory.EnumerateDirectories(Path.Combine(temp.Path, TestDb.PointsDirectory), ".trash", SearchOption.AllDirectories));

        await using var reader = TestDb.OpenInMemory();
        var scan = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);
        var rows = TestDb.Query(
            reader,
            $"SELECT COUNT(*), SUM(value_double), COUNT(date), MIN(date)::VARCHAR FROM {scan}").Single();
        Assert.Equal(3L, rows[0]);
        Assert.Equal(3.0, rows[1]);
        Assert.Equal(3L, rows[2]);
        Assert.Equal(DateOnly.FromDateTime(DateTime.UtcNow).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), rows[3]);

        var compression = TestDb.Scalar(
            reader,
            $"SELECT DISTINCT compression FROM parquet_metadata('{compactedFile.Replace('\\', '/')}') LIMIT 1");
        Assert.Equal("ZSTD", Convert.ToString(compression, CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task Compaction_DoesNotRewriteExistingCompactedFiles()
    {
        using var temp = new TempDirectory();
        await WriteDeltaFragmentsAsync(temp.Path, TestProvider.NewMeterName("compaction-first"), 2);

        var oldTimestamp = DateTime.UtcNow.AddMinutes(-30);
        foreach (var file in EnumerateTableFiles(temp.Path, TestDb.PointsDirectory))
        {
            File.SetLastWriteTimeUtc(file, oldTimestamp);
        }

        var options = CompactionOptions(temp.Path);
        using (var service = new ParquetMaintenanceService(options, new object()))
        {
            var first = service.RunOnce(DateTimeOffset.UtcNow);
            Assert.Equal(1, first.CompactedGroups);
        }

        var compactedFile = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory).Single();
        Assert.StartsWith("compact-", Path.GetFileName(compactedFile));
        var originalLength = new FileInfo(compactedFile).Length;

        await WriteDeltaFragmentsAsync(temp.Path, TestProvider.NewMeterName("compaction-second"), 2);
        var newFragments = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory)
            .Where(file => !string.Equals(file, compactedFile, StringComparison.OrdinalIgnoreCase))
            .ToList();
        Assert.Equal(2, newFragments.Count);

        foreach (var file in newFragments)
        {
            File.SetLastWriteTimeUtc(file, oldTimestamp);
        }

        // Make the existing compacted output old enough that the old candidate filter would select it.
        File.SetLastWriteTimeUtc(compactedFile, oldTimestamp);
        var compactedWriteTime = File.GetLastWriteTimeUtc(compactedFile);

        using (var service = new ParquetMaintenanceService(options, new object()))
        {
            var second = service.RunOnce(DateTimeOffset.UtcNow);

            // Only the two new part fragments are compacted; the existing compacted output is untouched.
            Assert.Equal(1, second.CompactedGroups);
        }

        var filesAfter = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory);
        Assert.Equal(2, filesAfter.Count);
        Assert.Contains(filesAfter, file => string.Equals(file, compactedFile, StringComparison.OrdinalIgnoreCase));
        Assert.Equal(compactedWriteTime, File.GetLastWriteTimeUtc(compactedFile));
        Assert.Equal(originalLength, new FileInfo(compactedFile).Length);
        Assert.Equal(2, filesAfter.Count(file => Path.GetFileName(file).StartsWith("compact-", StringComparison.Ordinal)));
        Assert.DoesNotContain(filesAfter, file => Path.GetFileName(file).StartsWith("part-", StringComparison.Ordinal));

        await using var reader = TestDb.OpenInMemory();
        var rows = TestDb.Query(
            reader,
            $"SELECT COUNT(*), SUM(value_double) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}").Single();
        Assert.Equal(4L, rows[0]);
        Assert.Equal(4.0, rows[1]);
    }

    [Fact]
    public async Task RunOnce_CanceledBeforeCompaction_LeavesFragmentsUntouched()
    {
        using var temp = new TempDirectory();
        await WriteDeltaFragmentsAsync(temp.Path, TestProvider.NewMeterName("compaction-canceled"), 2);

        var oldTimestamp = DateTime.UtcNow.AddMinutes(-30);
        foreach (var file in EnumerateTableFiles(temp.Path, TestDb.PointsDirectory))
        {
            File.SetLastWriteTimeUtc(file, oldTimestamp);
        }

        using var service = new ParquetMaintenanceService(CompactionOptions(temp.Path), new object());
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        var report = service.RunOnce(DateTimeOffset.UtcNow, cancellation.Token);

        Assert.Equal(0, report.CompactedGroups);
        var files = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory);
        Assert.Equal(2, files.Count);
        Assert.All(files, file => Assert.StartsWith("part-", Path.GetFileName(file)));
    }

    [Fact]
    public void BackgroundLoop_RequestStopCompletesPromptly()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            CompactionInterval = TimeSpan.FromHours(1),
            EnableBackgroundMaintenance = true,
        };

        using var service = new ParquetMaintenanceService(options, new object());
        service.Start();
        service.RequestStop();

        Assert.True(service.WaitForStop(2_000));
    }

    [Fact]
    public async Task Recovery_RestoresInterruptedCompactionSources_AndDropsRetiredFilesAfterPublication()
    {
        using var temp = new TempDirectory();
        var meterName = TestProvider.NewMeterName("recovery");
        await WriteDeltaFragmentsAsync(temp.Path, meterName, 2);

        var partitionDirectory = Path.GetDirectoryName(EnumerateTableFiles(temp.Path, TestDb.PointsDirectory).First())!;
        var originalFiles = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory).Select(Path.GetFileName).ToArray();
        Assert.Equal(2, originalFiles.Length);

        // Simulate a crash after retiring sources but before publishing the compacted file.
        var interruptedId = "interrupted-id";
        var interruptedTrash = Path.Combine(partitionDirectory, ".trash", interruptedId);
        Directory.CreateDirectory(interruptedTrash);
        foreach (var name in originalFiles)
        {
            var retiredPath = Path.Combine(interruptedTrash, name + ".retired");
            File.Move(Path.Combine(partitionDirectory, name!), retiredPath);
            File.SetLastWriteTimeUtc(retiredPath, DateTime.UtcNow);
        }

        var options = CompactionOptions(temp.Path);
        using var service = new ParquetMaintenanceService(options, new object());

        var restored = service.RunOnce(DateTimeOffset.UtcNow);
        Assert.Equal(2, restored.RestoredFragments);
        Assert.Equal(2, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.False(Directory.Exists(interruptedTrash));

        await using var reader = TestDb.OpenInMemory();
        var scan = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);
        Assert.Equal(2L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {scan}"));

        // Simulate a crash after publishing the compacted file but before deleting retired sources.
        var publishedId = "published-id";
        var publishedTrash = Path.Combine(partitionDirectory, ".trash", publishedId);
        Directory.CreateDirectory(publishedTrash);
        var sourceToRetire = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory).First();
        var retiredSourceName = Path.GetFileName(sourceToRetire) + ".retired";
        File.Move(sourceToRetire, Path.Combine(publishedTrash, retiredSourceName));
        var otherSource = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory).First();
        var publishedCompacted = Path.Combine(partitionDirectory, $"compact-{publishedId}.parquet");
        File.Copy(otherSource, publishedCompacted);
        File.SetLastWriteTimeUtc(publishedCompacted, DateTime.UtcNow);

        var afterPublish = service.RunOnce(DateTimeOffset.UtcNow);
        Assert.Equal(0, afterPublish.RestoredFragments);
        Assert.False(Directory.Exists(publishedTrash));
        Assert.True(File.Exists(publishedCompacted));
        Assert.False(File.Exists(Path.Combine(partitionDirectory, retiredSourceName[..^".retired".Length])));
    }

    [Fact]
    public async Task BackgroundTimer_CompactsEligibleFragmentsWithoutManualMaintenance()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            CompactionInterval = TimeSpan.FromMilliseconds(100),
            CompactionMinAge = TimeSpan.Zero,
            CompactionTargetFileBytes = 1024 * 1024,
            EnableBackgroundMaintenance = true,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("background-compaction");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.background_compaction");

        for (var i = 0; i < 2; i++)
        {
            counter.Add(1);
            Assert.True(provider.ForceFlush());
            Assert.True(exporter.ForceFlush());
        }

        Assert.Equal(2, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (DateTime.UtcNow < deadline)
        {
            var files = EnumerateTableFiles(temp.Path, TestDb.PointsDirectory);
            if (files.Count == 1 && Path.GetFileName(files[0]).StartsWith("compact-", StringComparison.Ordinal))
            {
                break;
            }

            await Task.Delay(25);
        }

        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.StartsWith("compact-", Path.GetFileName(EnumerateTableFiles(temp.Path, TestDb.PointsDirectory).Single()));

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(2L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    private static DuckDbMetricExporterOptions CompactionOptions(string dataDirectory) => new()
    {
        DataDirectory = dataDirectory,
        FlushAge = TimeSpan.FromHours(1),
        FlushRowThreshold = 1_000_000,
        MaxStagedRows = 2_000_000,
        CompactionMinAge = TimeSpan.FromMinutes(10),
        CompactionTargetFileBytes = 1024 * 1024,
        EnableBackgroundMaintenance = false,
    };

    private static Task WriteDeltaFragmentsAsync(string dataDirectory, string meterName, int count)
    {
        var options = CompactionOptions(dataDirectory);
        using var exporter = new DuckDbMetricExporter(options);
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.compaction");

        for (var i = 0; i < count; i++)
        {
            counter.Add(1);
            Assert.True(provider.ForceFlush());
            Assert.True(exporter.ForceFlush());
        }

        return Task.CompletedTask;
    }

    private static string CreatePartitionDir(string dataDirectory, string tableDirectory, DateOnly date, string? childDirectory = null)
    {
        var path = Path.Combine(
            dataDirectory,
            tableDirectory,
            string.Create(CultureInfo.InvariantCulture, $"date={date:yyyy-MM-dd}"));
        if (childDirectory is not null)
        {
            path = Path.Combine(path, childDirectory);
        }

        Directory.CreateDirectory(path);
        return path;
    }

    private static List<string> EnumerateTableFiles(string dataDirectory, string tableDirectory)
    {
        return Directory.EnumerateFiles(Path.Combine(dataDirectory, tableDirectory), "*.parquet", SearchOption.AllDirectories)
            .Where(file => !Path.GetRelativePath(Path.Combine(dataDirectory, tableDirectory), file)
                .Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
                .Any(part => part.StartsWith('.')))
            .ToList();
    }
}
