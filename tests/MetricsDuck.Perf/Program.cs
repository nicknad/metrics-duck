using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Runtime;
using System.Runtime.InteropServices;
using System.Text.Json;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

namespace MetricsDuck.Perf;

internal static class Program
{
    private static readonly string[] AllWorkloads = ["w1", "w2", "w3", "w3-partition-fanout"];

    public static int Main(string[] args)
    {
        try
        {
            var options = ParseArguments(args);
            if (options.ShowHelp)
            {
                PrintUsage();
                return 0;
            }

            var tempRoot = Path.Combine(
                Path.GetTempPath(),
                "metrics-duck-perf",
                string.Create(CultureInfo.InvariantCulture, $"run-{DateTime.UtcNow:yyyyMMddTHHmmssfff}-{Environment.ProcessId}"));
            _ = Directory.CreateDirectory(tempRoot);

            try
            {
                RunWarmup(tempRoot);

                var results = new List<ScenarioResult>();
                foreach (var scenario in options.Scenarios)
                {
                    WriteInvariant($"Running {scenario}...");
                    var result = string.Equals(scenario, "w4-manual", StringComparison.Ordinal)
                        ? MaintenanceProbe.Run(tempRoot, options.KeepData, options.Overrides)
                        : string.Equals(scenario, "w3-partition-fanout", StringComparison.Ordinal)
                            ? PartitionFanout.Run(tempRoot, options.KeepData, options.Arm, options.Overrides)
                            : Workloads.RunExporterWorkload(scenario, tempRoot, options.KeepData, options.Arm, options.Overrides);
                    results.Add(result);
                    PrintScenario(result);
                }

                var report = new BaselineReport
                {
                    GeneratedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                    Environment = new EnvironmentInfo
                    {
                        Framework = RuntimeInformation.FrameworkDescription,
                        Os = RuntimeInformation.OSDescription,
                        ProcessorCount = Environment.ProcessorCount,
                        ServerGc = GCSettings.IsServerGC,
                        StopwatchFrequency = Stopwatch.Frequency,
                    },
                    Scenarios = results,
                };

                var json = JsonSerializer.Serialize(report, new JsonSerializerOptions
                {
                    WriteIndented = true,
                    PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                });
                var outputPath = Path.GetFullPath(options.OutputPath ?? DefaultOutputPath(options.Scenarios, options.Arm));
                var outputDirectory = Path.GetDirectoryName(outputPath);
                if (!string.IsNullOrEmpty(outputDirectory))
                {
                    _ = Directory.CreateDirectory(outputDirectory);
                }

                File.WriteAllText(outputPath, json);
                WriteInvariant($"Wrote report: {outputPath}");
                if (options.KeepData)
                {
                    WriteInvariant($"Kept data under: {tempRoot}");
                }

                return 0;
            }
            finally
            {
                if (!options.KeepData)
                {
                    TryDeleteDirectory(tempRoot);
                }
            }
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine(ex);
            return 1;
        }
    }

    private static void RunWarmup(string tempRoot)
    {
        var warmupDirectory = Path.Combine(tempRoot, "_warmup");
        _ = Directory.CreateDirectory(warmupDirectory);
        var meterName = string.Create(CultureInfo.InvariantCulture, $"MetricsDuck.Perf.warmup.{Guid.NewGuid():N}");
        using var meter = new Meter(meterName);
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = warmupDirectory,
            ExportIntervalMilliseconds = 3_600_000,
            ExportTimeoutMilliseconds = 120_000,
            TemporalityPreference = MetricReaderTemporalityPreference.Delta,
            FlushAge = TimeSpan.FromMinutes(10),
            FlushRowThreshold = 1,
            FlushByteThreshold = 0,
            IncludeExemplars = true,
            EnableBackgroundMaintenance = false,
        };
        // Block-scoped so the provider and exporter (and its writer-lock handle) are
        // disposed before the warmup directory is deleted below.
        {
            using var exporter = new DuckDbMetricExporter(options);
#pragma warning disable IDISP001 // The meter provider owns the reader after AddReader and disposes it on provider disposal.
            var reader = new PeriodicExportingMetricReader(exporter, 3_600_000, 120_000)
            {
                TemporalityPreference = MetricReaderTemporalityPreference.Delta,
            };
#pragma warning restore IDISP001
            using var provider = Sdk.CreateMeterProviderBuilder()
                .AddMeter(meterName)
                .ConfigureResource(resource => resource.AddService("metrics-duck-perf", serviceInstanceId: "warmup"))
                .AddView("perf.warmup.histogram", new ExplicitBucketHistogramConfiguration { Boundaries = [1, 5, 10, 50, 100] })
                .AddReader(reader)
                .Build();
            var counter = meter.CreateCounter<long>("perf.warmup.counter");
            var histogram = meter.CreateHistogram<double>("perf.warmup.histogram");
            for (var i = 0; i < 3; i++)
            {
                counter.Add(1, new KeyValuePair<string, object?>("warmup", "counter"));
                histogram.Record(12.5, new KeyValuePair<string, object?>("warmup", "histogram"));
                if (!provider.ForceFlush(120_000))
                {
                    throw new InvalidOperationException("Warmup provider ForceFlush failed.");
                }
            }

            if (!exporter.ForceFlush(120_000))
            {
                throw new InvalidOperationException("Warmup exporter ForceFlush failed.");
            }
        }

        TryDeleteDirectory(warmupDirectory);
    }

    private static void PrintScenario(ScenarioResult result)
    {
        WriteInvariant($"=== {result.Scenario} ===");
        WriteInvariant($"  {result.Description}");
        WriteInvariant($"  rows: points={result.Rows.Points}, histograms={result.Rows.Histograms}, exemplars={result.Rows.Exemplars}, match={result.Rows.Match}");
        WriteInvariant($"  files: total={result.Files.TotalFiles}, bytes={result.Files.TotalBytes}; reader query p50={result.ReaderQuery.MedianMs:F3} ms");
        WriteInvariant($"  ProviderForceFlush ms: p50={result.ProviderForceFlush.P50Ms:F3} p95={result.ProviderForceFlush.P95Ms:F3} p99={result.ProviderForceFlush.P99Ms:F3} max={result.ProviderForceFlush.MaxMs:F3}; final exporter flush={result.ExporterFinalFlushMs:F3} ms; wall={result.WallClockMs:F3} ms");
        WriteInvariant($"  cpu={result.Resources.ProcessCpuMs:F1} ms, alloc={result.Resources.AllocatedBytes} B, GC={result.Resources.Gen0Collections}/{result.Resources.Gen1Collections}/{result.Resources.Gen2Collections}, workingSet={result.Resources.WorkingSetBytes} B, failures={result.FailureEvents}");
        if (result.Maintenance is { } maintenance)
        {
            WriteInvariant(
                $"  maintenance: seededFiles={maintenance.SeededFiles} seededBytes={maintenance.SeededBytes} seededActiveRows={maintenance.SeededActiveRows} filesAfterStartup={maintenance.FilesAfterStartup} startup={maintenance.StartupMs:F1} ms pass1={maintenance.Pass1Ms:F1} ms groups={maintenance.Pass1CompactedGroups} removed={maintenance.Pass1RemovedPartitions} pass2={maintenance.Pass2Ms:F1} ms groups={maintenance.Pass2CompactedGroups} completion={maintenance.CompletionPassMs:F1} ms groups={maintenance.CompletionCompactedGroups} filesAfter={maintenance.FilesAfter}");
        }

        Write("  stages:");
        foreach (var (stage, summary) in result.Profile.Stages)
        {
            WriteInvariant($"    {stage,-24} count={summary.Count,5} total={summary.TotalMs,10:F3} ms mean={summary.MeanMs,8:F3} ms p50={summary.P50Ms,8:F3} ms p95={summary.P95Ms,8:F3} ms max={summary.MaxMs,8:F3} ms");
        }
    }

    private static ParsedOptions ParseArguments(string[] args)
    {
        string? scenarioValue = null;
        string? outputPath = null;
        var armName = "default";
        var keepData = false;
        int? flushAgeMs = null;
        int? flushRowThreshold = null;
        long? flushByteThreshold = null;
        bool? partitionByHour = null;
        int iterationDelayMs = 0;
        bool? enableMaintenance = null;
        int? compactionIntervalMs = null;
        int? compactionMinAgeMs = null;
        int? maxExportBatchSize = null;
        for (var i = 0; i < args.Length; i++)
        {
            var arg = args[i];
            switch (arg)
            {
                case "--scenario":
                    scenarioValue = NextValue(args, ref i, arg);
                    break;
                case "--output":
                    outputPath = NextValue(args, ref i, arg);
                    break;
                case "--arm":
                    armName = NextValue(args, ref i, arg);
                    break;
                case "--flush-age-ms":
                    flushAgeMs = ParseInt(NextValue(args, ref i, arg), arg);
                    break;
                case "--flush-row-threshold":
                    flushRowThreshold = ParseInt(NextValue(args, ref i, arg), arg);
                    break;
                case "--flush-byte-threshold":
                    flushByteThreshold = ParseLong(NextValue(args, ref i, arg), arg);
                    break;
                case "--partition-by-hour":
                    partitionByHour = ParseBool(NextValue(args, ref i, arg), arg);
                    break;
                case "--iteration-delay-ms":
                    iterationDelayMs = ParseInt(NextValue(args, ref i, arg), arg);
                    break;
                case "--enable-maintenance":
                    enableMaintenance = ParseBool(NextValue(args, ref i, arg), arg);
                    break;
                case "--compaction-interval-ms":
                    compactionIntervalMs = ParseInt(NextValue(args, ref i, arg), arg);
                    break;
                case "--compaction-min-age-ms":
                    compactionMinAgeMs = ParseInt(NextValue(args, ref i, arg), arg);
                    break;
                case "--max-export-batch-size":
                    maxExportBatchSize = ParseInt(NextValue(args, ref i, arg), arg);
                    break;
                case "--keep-data":
                    keepData = true;
                    break;
                case "--help":
                case "-h":
                    return new ParsedOptions(
                        [],
                        outputPath,
                        keepData,
                        ShowHelp: true,
                        CopyExperimentArms.Get("default"),
                        new WorkloadOverrides());
                default:
                    throw new ArgumentException(
                        string.Create(CultureInfo.InvariantCulture, $"Unknown argument '{arg}'. Use --help for usage."),
                        nameof(args));
            }
        }

        var scenes = ExpandScenarios(scenarioValue ?? "all");
        var overrides = new WorkloadOverrides
        {
            FlushAgeMs = flushAgeMs,
            FlushRowThreshold = flushRowThreshold,
            FlushByteThreshold = flushByteThreshold,
            PartitionByHour = partitionByHour,
            IterationDelayMs = iterationDelayMs,
            EnableBackgroundMaintenance = enableMaintenance,
            CompactionIntervalMs = compactionIntervalMs,
            CompactionMinAgeMs = compactionMinAgeMs,
            MaxExportBatchSize = maxExportBatchSize,
        };
        return new ParsedOptions(scenes, outputPath, keepData, ShowHelp: false, CopyExperimentArms.Get(armName), overrides);
    }

    private static int ParseInt(string value, string option)
    {
        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
        {
            throw new ArgumentException(string.Create(CultureInfo.InvariantCulture, $"Invalid integer for {option}: '{value}'."), nameof(value));
        }

        return parsed;
    }

    private static long ParseLong(string value, string option)
    {
        if (!long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
        {
            throw new ArgumentException(string.Create(CultureInfo.InvariantCulture, $"Invalid integer for {option}: '{value}'."), nameof(value));
        }

        return parsed;
    }

    private static bool ParseBool(string value, string option)
    {
        if (!bool.TryParse(value, out var parsed))
        {
            throw new ArgumentException(string.Create(CultureInfo.InvariantCulture, $"Invalid boolean for {option}: '{value}'."), nameof(value));
        }

        return parsed;
    }

    private static string NextValue(string[] args, ref int index, string option)
    {
        if (index + 1 >= args.Length)
        {
            throw new ArgumentException(
                string.Create(CultureInfo.InvariantCulture, $"Missing value for {option}."),
                nameof(option));
        }

        index++;
        return args[index];
    }

    private static List<string> ExpandScenarios(string value)
    {
        var requested = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var result = new List<string>();
        foreach (var item in requested)
        {
            switch (item.ToLowerInvariant())
            {
                case "all":
                    result.AddRange(AllWorkloads);
                    break;
                case "w1":
                    result.Add("w1");
                    break;
                case "w1-big":
                    result.Add("w1-big");
                    break;
                case "w2":
                    result.Add("w2");
                    break;
                case "w3":
                    result.Add("w3");
                    result.Add("w3-partition-fanout");
                    break;
                case "w3-real":
                    result.Add("w3");
                    break;
                case "w4":
                    result.Add("w4");
                    break;
                case "w4-manual":
                    result.Add("w4-manual");
                    break;
                case "w3-partition-fanout":
                    result.Add("w3-partition-fanout");
                    break;
                default:
                    throw new ArgumentException(
                        string.Create(CultureInfo.InvariantCulture, $"Unknown scenario '{item}'. Use w1, w2, w3, w3-partition-fanout, or all."),
                        nameof(value));
            }
        }

        return result.Distinct(StringComparer.Ordinal).ToList();
    }

    private static string DefaultOutputPath(IReadOnlyList<string> scenarios, CopyExperimentArm arm)
    {
        var suffix = scenarios.Count == 1 ? scenarios[0] : "all";

        // w4-manual ignores the arm, so an arm suffix would mislabel its output file.
        var ignoresArm = scenarios.Count == 1 && string.Equals(scenarios[0], "w4-manual", StringComparison.Ordinal);
        if (!ignoresArm && !string.Equals(arm.Name, "default", StringComparison.Ordinal))
        {
            suffix = string.Create(CultureInfo.InvariantCulture, $"{suffix}-{arm.Name}");
        }

        return Path.Combine("artifacts", "perf", string.Create(CultureInfo.InvariantCulture, $"baseline-{suffix}.json"));
    }

    private static void PrintUsage()
    {
        Write("Usage: dotnet run -c Release --project tests/MetricsDuck.Perf -- [--scenario w1|w1-big|w2|w3|w3-real|w3-partition-fanout|w4|w4-manual|all] [--arm <name>] [--output <path>] [--keep-data]");
        Write("  E1 overrides: [--flush-age-ms <n>] [--flush-row-threshold <n>] [--flush-byte-threshold <n>] [--partition-by-hour true|false] [--iteration-delay-ms <n>]");
        Write("  E3 overrides: [--enable-maintenance true|false] [--compaction-interval-ms <n>] [--compaction-min-age-ms <n>]");
        Write("  E2 override: [--max-export-batch-size <n>]");
        Write("  Defaults: --scenario all, --arm default, --output artifacts/perf/baseline-<scenario>[-<arm>].json, data directories cleaned after verification.");
        WriteInvariant($"  COPY arms: {string.Join(", ", CopyExperimentArms.Names)}");
    }

    private static void Write(string text) => Console.WriteLine(text);

    private static void WriteInvariant(FormattableString text) => Console.WriteLine(text.ToString(CultureInfo.InvariantCulture));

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

    private sealed record ParsedOptions(
        IReadOnlyList<string> Scenarios,
        string? OutputPath,
        bool KeepData,
        bool ShowHelp,
        CopyExperimentArm Arm,
        WorkloadOverrides Overrides);
}
