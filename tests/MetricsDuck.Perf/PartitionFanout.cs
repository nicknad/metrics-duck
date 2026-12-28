using System.Diagnostics;
using System.Globalization;
using MetricsDuck.Internal;

namespace MetricsDuck.Perf;

internal static class PartitionFanout
{
    private const int RowsPerPartition = 30_000;

    public static ScenarioResult Run(string tempRoot, bool keepData, CopyExperimentArm arm, WorkloadOverrides overrides)
    {
        var scenarioName = "w3-partition-fanout";
        if (arm.UseOffThreadFlush)
        {
            // This scenario stages through DuckDbMetricStore directly, where the
            // off-thread experiment flag has no effect; reject it instead of silently
            // measuring the single-store path under an offthread label.
            throw new InvalidOperationException(
                "The offthread arm is not supported by the w3-partition-fanout scenario; use the exporter workloads (w2/w3) for off-thread flush measurements.");
        }

        var dataDirectory = Path.Combine(tempRoot, scenarioName);
        _ = Directory.CreateDirectory(dataDirectory);

        var timestamps = new[]
        {
            new DateTimeOffset(2026, 12, 20, 23, 30, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 12, 21, 0, 30, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 12, 21, 1, 30, 0, TimeSpan.Zero),
        };
        var batch = BuildBatch(timestamps);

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
            ExportIntervalMilliseconds = 3_600_000,
            ExportTimeoutMilliseconds = 120_000,
            FlushAge = TimeSpan.FromMinutes(10),
            FlushRowThreshold = RowsPerPartition * timestamps.Length,
            FlushByteThreshold = 0,
            PartitionByHour = true,
            IncludeExemplars = false,
            EnableBackgroundMaintenance = false,
            CopyExperiment = arm.Options,
            UseArrowMapStaging = arm.UseArrowMapStaging,
            UseOffThreadFlushExperiment = arm.UseOffThreadFlush,
            UsePrecomputedRowMetadata = arm.UsePrecomputedRowMetadata,
            UseLazyAppenders = arm.UseLazyAppenders,
        };
        overrides.ApplyTo(options);

        var collector = new ProfileCollector();
        using (MetricsDuckProfiler.Attach(collector))
        {
            using var store = new DuckDbMetricStore(options);
            var status = store.StageAndMaybeFlush(batch, DateTimeOffset.UtcNow);
            if (status != StageStatus.Success)
            {
                throw new InvalidOperationException(
                    string.Create(CultureInfo.InvariantCulture, $"Partition fanout staging returned {status}."));
            }
        }

        var profile = collector.Snapshot();
        var failureEvents = listener.Count;
        var expectedRows = (long)RowsPerPartition * timestamps.Length;

        // Capture resource usage before the validation queries below so their CPU and
        // allocations are not attributed to the workload.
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

        var rows = DuckDbChecks.CountRows(dataDirectory, expectedRows, expectedHistograms: 0, minimumExemplars: 0);
        var files = DuckDbChecks.SummarizeFiles(dataDirectory);
        var readerQuery = DuckDbChecks.MeasureReaderQuery(dataDirectory);

        if (!keepData)
        {
            TryDeleteDirectory(dataDirectory);
        }

        if (failureEvents > 0)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Partition fanout observed {failureEvents} warning/error event(s)."));
        }

        if (!rows.Match)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Partition fanout row mismatch: {rows.Points}/{rows.ExpectedPoints}."));
        }

        var pointFiles = files.FilesByTable[MetricsDuckSchema.Tables.MetricPoints];
        var expectedPointFiles = options.PartitionByHour
            ? timestamps.Length
            : timestamps.Select(static value => value.UtcDateTime.Date).Distinct().Count();
        if (pointFiles != expectedPointFiles)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Partition fanout expected {expectedPointFiles} point files but found {pointFiles}."));
        }

        var configuration = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["measurementSource"] = "MetricBatch staged directly into DuckDbMetricStore (no OTel collection/materialization)",
            ["timestampsUtc"] = timestamps.Select(static value => value.ToString("O", CultureInfo.InvariantCulture)).ToArray(),
            ["rowsPerPartition"] = RowsPerPartition,
            ["totalRows"] = expectedRows,
            ["flushRowThreshold"] = options.FlushRowThreshold,
            ["flushByteThreshold"] = options.FlushByteThreshold,
            ["flushAgeMs"] = (long)options.FlushAge.TotalMilliseconds,
            ["partitionByHour"] = options.PartitionByHour,
            ["includeExemplars"] = false,
            ["enableBackgroundMaintenance"] = false,
        };
        CopyExperimentArms.AddConfiguration(configuration, arm);
        overrides.AddConfiguration(configuration);

        return new ScenarioResult
        {
            Scenario = scenarioName,
            Description = "Direct store partition fanout: 90k rows in one batch across 2 UTC dates and 3 hourly partitions, threshold flush.",
            Configuration = configuration,
            Iterations = 1,
            Profile = profile,
            Rows = rows,
            Files = files,
            ReaderQuery = readerQuery,
            Resources = resources,
            FailureEvents = failureEvents,
            DataDirectory = keepData ? dataDirectory : null,
        };
    }

    private static MetricBatch BuildBatch(IReadOnlyList<DateTimeOffset> timestamps)
    {
        var batch = new MetricBatch();
        var attributeKeys = new[] { "region", "zone", "route", "method", "status", "pod", "shard", "tier" };
        var attributeValues = new[] { "region-0", "zone-0", "/fanout/0", "GET", "200", "pod-0", "0", "tier-0" };
        var resourceKeys = new[] { "service.name", "service.instance.id", "deployment.environment", "host.name" };
        var resourceValues = new[] { "metrics-duck-perf", "fanout", "perf", Environment.MachineName };

        foreach (var timestamp in timestamps)
        {
            for (var i = 0; i < RowsPerPartition; i++)
            {
                batch.Add(new MetricPointRecord(
                    timestamp,
                    "perf.partition_fanout",
                    "1",
                    "LongSum",
                    "Delta",
                    1.0,
                    attributeKeys,
                    attributeValues,
                    resourceKeys,
                    resourceValues,
                    IsOverflow: false));
            }
        }

        return batch;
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
