using System.Diagnostics;
using System.Globalization;
using MetricsDuck.Internal;

namespace MetricsDuck.Perf;

internal static class MaintenanceProbe
{
    public static ScenarioResult Run(string tempRoot, bool keepData, WorkloadOverrides overrides)
    {
        const string ScenarioName = "w4-manual";
        var dataDirectory = Path.Combine(tempRoot, ScenarioName);
        _ = Directory.CreateDirectory(dataDirectory);
        var seed = W4Seed.Seed(dataDirectory);

        using var listener = new FailureEventListener();
        using var process = Process.GetCurrentProcess();
        var cpuStart = process.TotalProcessorTime;
        var allocatedStart = GC.GetTotalAllocatedBytes(precise: false);
        var gen0Start = GC.CollectionCount(0);
        var gen1Start = GC.CollectionCount(1);
        var gen2Start = GC.CollectionCount(2);

        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = dataDirectory,
            EnableBackgroundMaintenance = false,
        };
        overrides.ApplyTo(options);

        double startupMs;
        double pass1Ms;
        double pass2Ms;
        int filesAfterStartup;
        DuckDbMetricMaintenanceResult pass1;
        DuckDbMetricMaintenanceResult pass2;
        FileSummary files;
        RowCounts rows;
        ReaderQueryResult readerQuery;

        var startupWatch = Stopwatch.StartNew();
        using (var exporter = new DuckDbMetricExporter(options))
        {
            startupWatch.Stop();
            startupMs = Math.Round(startupWatch.Elapsed.TotalMilliseconds, 3);

            // Count-only enumeration (no per-file sizes) to keep the resource window
            // free of the heavier SummarizeFiles pass while preserving the
            // post-startup/pre-pass meaning of this evidence.
            filesAfterStartup = Directory.EnumerateFiles(dataDirectory, "*.parquet", SearchOption.AllDirectories).Count();

            var pass1Watch = Stopwatch.StartNew();
            pass1 = exporter.RunMaintenanceOnce();
            pass1Watch.Stop();
            pass1Ms = Math.Round(pass1Watch.Elapsed.TotalMilliseconds, 3);

            var pass2Watch = Stopwatch.StartNew();
            pass2 = exporter.RunMaintenanceOnce();
            pass2Watch.Stop();
            pass2Ms = Math.Round(pass2Watch.Elapsed.TotalMilliseconds, 3);
        }

        // Capture resource usage before the validation queries below so their CPU and
        // allocations are not attributed to startup/maintenance.
        process.Refresh();
        var resources = new ResourceUsage
        {
            ProcessCpuMs = Math.Round((process.TotalProcessorTime - cpuStart).TotalMilliseconds, 3),
            AllocatedBytes = GC.GetTotalAllocatedBytes(precise: false) - allocatedStart,
            WorkingSetBytes = process.WorkingSet64,
            PeakWorkingSetBytes = process.PeakWorkingSet64,
            Gen0Collections = GC.CollectionCount(0) - gen0Start,
            Gen1Collections = GC.CollectionCount(1) - gen1Start,
            Gen2Collections = GC.CollectionCount(2) - gen2Start,
        };

        files = DuckDbChecks.SummarizeFiles(dataDirectory);
        rows = DuckDbChecks.CountRows(dataDirectory, seed.ActiveRows, expectedHistograms: 0, minimumExemplars: 0);
        readerQuery = DuckDbChecks.MeasureReaderQuery(dataDirectory);

        if (!keepData)
        {
            TryDeleteDirectory(dataDirectory);
        }

        var failureEvents = listener.Count;
        if (failureEvents > 0)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Maintenance probe observed {failureEvents} warning/error event(s)."));
        }

        if (pass1.Error is not null || pass2.Error is not null)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Maintenance probe failed: {pass1.Error ?? pass2.Error}."));
        }

        if (!rows.Match)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Maintenance probe row mismatch: {rows.Points}/{rows.ExpectedPoints}."));
        }

        var configuration = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["measurementSource"] = "W4 seeded corpus, manual RunMaintenanceOnce twice, no exports",
            ["seededFiles"] = seed.Files,
            ["seededBytes"] = seed.Bytes,
            ["seededActiveRows"] = seed.ActiveRows,
            ["seededActiveFiles"] = seed.ActiveFiles,
            ["seededExpiredFiles"] = seed.ExpiredFiles,
            ["enableBackgroundMaintenance"] = options.EnableBackgroundMaintenance,
            ["compactionIntervalMs"] = (long)options.CompactionInterval.TotalMilliseconds,
            ["compactionMinAgeMs"] = (long)options.CompactionMinAge.TotalMilliseconds,
            ["retentionMs"] = (long)options.RetentionPeriod.TotalMilliseconds,
        };
        overrides.AddConfiguration(configuration);

        return new ScenarioResult
        {
            Scenario = ScenarioName,
            Description = "Seeded W4 maintenance probe: startup retention/recovery, then two synchronous maintenance passes with no exports.",
            Configuration = configuration,
            Iterations = 2,
            WallClockMs = Math.Round(startupMs + pass1Ms + pass2Ms, 3),
            Profile = new ProfileSummary(),
            Rows = rows,
            Files = files,
            ReaderQuery = readerQuery,
            Maintenance = new MaintenanceEvidence
            {
                SeededFiles = seed.Files,
                SeededBytes = seed.Bytes,
                SeededActiveRows = seed.ActiveRows,
                FilesAfterStartup = filesAfterStartup,
                StartupMs = startupMs,
                Pass1Ms = pass1Ms,
                Pass1CompactedGroups = pass1.CompactedGroups,
                Pass1RemovedPartitions = pass1.RemovedPartitions,
                Pass2Ms = pass2Ms,
                Pass2CompactedGroups = pass2.CompactedGroups,
                FilesAfter = files.TotalFiles,
            },
            Resources = resources,
            FailureEvents = failureEvents,
            DataDirectory = keepData ? dataDirectory : null,
        };
    }

    private static void TryDeleteDirectory(string path)
    {
        for (var attempt = 0; attempt < 3; attempt++)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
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
