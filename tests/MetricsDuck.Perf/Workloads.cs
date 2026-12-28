using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using MetricsDuck.Internal;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

namespace MetricsDuck.Perf;

internal sealed record WorkloadSpec(
    string Name,
    string Description,
    int Iterations,
    int CounterInstruments,
    int SeriesPerCounter,
    int HistogramInstruments,
    int SeriesPerHistogram,
    int TagsPerSeries,
    bool Exemplars,
    bool PartitionByHour,
    TimeSpan FlushAge,
    int FlushRowThreshold,
    long FlushByteThreshold);

internal static class Workloads
{
    private const int ExportTimeoutMilliseconds = 120_000;
    private static readonly double[] ExplicitBounds = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000];

    public static WorkloadSpec Spec(string name) => name switch
    {
        "w1" => new WorkloadSpec(
            Name: "w1",
            Description: "Low-rate sample-like counters: 20 instruments x 10 series = 200 points/export, 30 exports, row flush every 1,000 rows.",
            Iterations: 30,
            CounterInstruments: 20,
            SeriesPerCounter: 10,
            HistogramInstruments: 0,
            SeriesPerHistogram: 0,
            TagsPerSeries: 5,
            Exemplars: false,
            PartitionByHour: false,
            FlushAge: TimeSpan.FromMinutes(10),
            FlushRowThreshold: 1_000,
            FlushByteThreshold: 0),
        "w1-big" => Spec("w1") with
        {
            Name = "w1-big",
            Description = "Fewer transaction boundaries: 20 instruments x 50 series = 1,000 points/export, 6 exports = 6,000 rows.",
            Iterations = 6,
            SeriesPerCounter = 50,
        },
        "w2" => new WorkloadSpec(
            Name: "w2",
            Description: "Steady medium cardinality: 8k counter series + 2k histogram series per export, 20 exports, row flush every 100,000 rows.",
            Iterations: 20,
            CounterInstruments: 8,
            SeriesPerCounter: 1_000,
            HistogramInstruments: 2,
            SeriesPerHistogram: 1_000,
            TagsPerSeries: 8,
            Exemplars: false,
            PartitionByHour: false,
            FlushAge: TimeSpan.FromMinutes(10),
            FlushRowThreshold: 100_000,
            FlushByteThreshold: 0),
        "w3" => new WorkloadSpec(
            Name: "w3",
            Description: "High-cardinality burst: 20k counter series + 5k histogram series per export, exemplars always on, hourly partitions, 8 exports, row flush every 100,000 rows.",
            Iterations: 8,
            CounterInstruments: 20,
            SeriesPerCounter: 1_000,
            HistogramInstruments: 5,
            SeriesPerHistogram: 1_000,
            TagsPerSeries: 8,
            Exemplars: true,
            PartitionByHour: true,
            FlushAge: TimeSpan.FromMinutes(10),
            FlushRowThreshold: 100_000,
            FlushByteThreshold: 0),
        "w4" => Spec("w2") with
        {
            Name = "w4",
            Description = "W4 maintenance corpus (14 active days x 50 old fragments + 2 expired days x 50) with W2 export load and overridable maintenance settings.",
        },
        _ => throw new ArgumentOutOfRangeException(nameof(name), name, "Unknown workload."),
    };

    public static ScenarioResult RunExporterWorkload(
        string name,
        string tempRoot,
        bool keepData,
        CopyExperimentArm arm,
        WorkloadOverrides overrides)
    {
        var spec = Spec(name);
        var dataDirectory = Path.Combine(tempRoot, name);
        _ = Directory.CreateDirectory(dataDirectory);
        W4SeedInfo? seedInfo = null;
        if (string.Equals(name, "w4", StringComparison.Ordinal))
        {
            seedInfo = W4Seed.Seed(dataDirectory);
        }

        var counterNames = Enumerable.Range(0, spec.CounterInstruments)
            .Select(static index => string.Create(CultureInfo.InvariantCulture, $"perf.counter.{index}"))
            .ToArray();
        var histogramNames = Enumerable.Range(0, spec.HistogramInstruments)
            .Select(static index => string.Create(CultureInfo.InvariantCulture, $"perf.histogram.{index}"))
            .ToArray();
        var meterName = string.Create(CultureInfo.InvariantCulture, $"MetricsDuck.Perf.{spec.Name}.{Guid.NewGuid():N}");

        using var listener = new FailureEventListener();
        using var process = Process.GetCurrentProcess();
        var cpuStart = process.TotalProcessorTime;
        var allocatedStart = GC.GetTotalAllocatedBytes(precise: false);
        var gen0Start = GC.CollectionCount(0);
        var gen1Start = GC.CollectionCount(1);
        var gen2Start = GC.CollectionCount(2);

        var collector = new ProfileCollector();
        var flushSamples = new List<double>(spec.Iterations);
        var finalFlushMs = 0.0;
        int failureEvents;
        double? completionPassMs = null;
        int? completionGroups = null;
        int? completionRemoved = null;
        var wallClock = Stopwatch.StartNew();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = dataDirectory,
            ExportIntervalMilliseconds = 3_600_000,
            ExportTimeoutMilliseconds = ExportTimeoutMilliseconds,
            TemporalityPreference = MetricReaderTemporalityPreference.Delta,
            FlushAge = spec.FlushAge,
            FlushRowThreshold = spec.FlushRowThreshold,
            FlushByteThreshold = spec.FlushByteThreshold,
            PartitionByHour = spec.PartitionByHour,
            IncludeExemplars = true,
            EnableBackgroundMaintenance = false,
            CopyExperiment = arm.Options,
            UseArrowMapStaging = arm.UseArrowMapStaging,
            UseOffThreadFlushExperiment = arm.UseOffThreadFlush,
            UsePrecomputedRowMetadata = arm.UsePrecomputedRowMetadata,
            UseLazyAppenders = arm.UseLazyAppenders,
        };
        overrides.ApplyTo(options);

        using (MetricsDuckProfiler.Attach(collector))
        {
            using var meter = new Meter(meterName);
            using var exporter = new DuckDbMetricExporter(options);
#pragma warning disable IDISP001 // The meter provider owns the reader after AddReader and disposes it on provider disposal.
            var reader = new PeriodicExportingMetricReader(exporter, 3_600_000, ExportTimeoutMilliseconds, overrides.MaxExportBatchSize)
            {
                TemporalityPreference = MetricReaderTemporalityPreference.Delta,
            };
#pragma warning restore IDISP001

            var builder = Sdk.CreateMeterProviderBuilder()
                .AddMeter(meterName)
                .ConfigureResource(resource => ConfigureResource(resource, spec.Name))
                .AddReader(reader);

            foreach (var histogramName in histogramNames)
            {
                _ = builder.AddView(histogramName, new ExplicitBucketHistogramConfiguration { Boundaries = ExplicitBounds });
            }

            if (spec.Exemplars)
            {
                _ = builder.SetExemplarFilter(ExemplarFilterType.AlwaysOn);
            }

            using var provider = builder.Build();
            var counterSeries = new List<CounterSeries>(
                checked(spec.CounterInstruments * spec.SeriesPerCounter));
            for (var instrumentIndex = 0; instrumentIndex < spec.CounterInstruments; instrumentIndex++)
            {
                var instrument = meter.CreateCounter<long>(counterNames[instrumentIndex], unit: "1");
                for (var seriesIndex = 0; seriesIndex < spec.SeriesPerCounter; seriesIndex++)
                {
                    counterSeries.Add(new CounterSeries(
                        instrument,
                        BuildTags(instrumentIndex, seriesIndex, spec.TagsPerSeries, histograms: false)));
                }
            }

            var histogramSeries = new List<HistogramSeries>(
                checked(spec.HistogramInstruments * spec.SeriesPerHistogram));
            for (var instrumentIndex = 0; instrumentIndex < spec.HistogramInstruments; instrumentIndex++)
            {
                var instrument = meter.CreateHistogram<double>(histogramNames[instrumentIndex], unit: "ms");
                for (var seriesIndex = 0; seriesIndex < spec.SeriesPerHistogram; seriesIndex++)
                {
                    histogramSeries.Add(new HistogramSeries(
                        instrument,
                        BuildTags(instrumentIndex, seriesIndex, spec.TagsPerSeries, histograms: true),
                        1.0 + ((instrumentIndex + seriesIndex) % 20)));
                }
            }

            {
                for (var iteration = 0; iteration < spec.Iterations; iteration++)
                {
                    foreach (var series in counterSeries)
                    {
                        series.Instrument.Add(1, series.Tags);
                    }

                    foreach (var series in histogramSeries)
                    {
                        series.Instrument.Record(series.Value, series.Tags);
                    }

                    if (overrides.IterationDelayMs > 0)
                    {
                        Thread.Sleep(overrides.IterationDelayMs);
                    }

                    var stopwatch = Stopwatch.StartNew();
                    var flushed = provider.ForceFlush(ExportTimeoutMilliseconds);
                    stopwatch.Stop();
                    if (!flushed)
                    {
                        throw new InvalidOperationException(
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"Workload {spec.Name} iteration {iteration}: provider ForceFlush failed. Status: {exporter.GetStatus().LastFailure}."));
                    }

                    flushSamples.Add(Math.Round(stopwatch.Elapsed.TotalMilliseconds, 3));
                }

                var finalStopwatch = Stopwatch.StartNew();
                if (!exporter.ForceFlush(ExportTimeoutMilliseconds))
                {
                    throw new InvalidOperationException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"Workload {spec.Name}: final exporter ForceFlush failed. Status: {exporter.GetStatus().LastFailure}."));
                }

                finalStopwatch.Stop();
                finalFlushMs = Math.Round(finalStopwatch.Elapsed.TotalMilliseconds, 3);

                if (seedInfo is not null && options.EnableBackgroundMaintenance)
                {
                    var completionWatch = Stopwatch.StartNew();
                    var completionResult = exporter.RunMaintenanceOnce();
                    completionWatch.Stop();
                    completionPassMs = Math.Round(completionWatch.Elapsed.TotalMilliseconds, 3);
                    completionGroups = completionResult.CompactedGroups;
                    completionRemoved = completionResult.RemovedPartitions;
                }
            }
        }

        wallClock.Stop();
        failureEvents = listener.Count;
        var profile = collector.Snapshot();

        var expectedPoints = ((long)spec.Iterations * spec.CounterInstruments * spec.SeriesPerCounter)
            + (seedInfo?.ActiveRows ?? 0);
        var expectedHistograms = (long)spec.Iterations * spec.HistogramInstruments * spec.SeriesPerHistogram;
        long? minimumExemplars = spec.Exemplars ? 1 : 0;
        // Capture resource usage before the validation queries below so their CPU and
        // allocations are not attributed to the workload. (PeakWorkingSetBytes is
        // process-cumulative and cannot be windowed.)
        process.Refresh();
        var cpuElapsed = process.TotalProcessorTime - cpuStart;
        var resourceUsage = new ResourceUsage
        {
            ProcessCpuMs = Math.Round(cpuElapsed.TotalMilliseconds, 3),
            AllocatedBytes = GC.GetTotalAllocatedBytes(precise: false) - allocatedStart,
            WorkingSetBytes = process.WorkingSet64,
            PeakWorkingSetBytes = process.PeakWorkingSet64,
            Gen0Collections = GC.CollectionCount(0) - gen0Start,
            Gen1Collections = GC.CollectionCount(1) - gen1Start,
            Gen2Collections = GC.CollectionCount(2) - gen2Start,
        };

        var rows = DuckDbChecks.CountRows(dataDirectory, expectedPoints, expectedHistograms, minimumExemplars);
        var files = DuckDbChecks.SummarizeFiles(dataDirectory);
        var readerQuery = DuckDbChecks.MeasureReaderQuery(dataDirectory);

        var configuration = BuildConfiguration(spec, arm, options, overrides);
        if (seedInfo is not null)
        {
            configuration["seededFiles"] = seedInfo.Files;
            configuration["seededBytes"] = seedInfo.Bytes;
            configuration["seededActiveRows"] = seedInfo.ActiveRows;
            configuration["seededActiveFiles"] = seedInfo.ActiveFiles;
            configuration["seededExpiredFiles"] = seedInfo.ExpiredFiles;
        }

        var maintenanceEvidence = seedInfo is null
            ? null
            : new MaintenanceEvidence
            {
                SeededFiles = seedInfo.Files,
                SeededBytes = seedInfo.Bytes,
                SeededActiveRows = seedInfo.ActiveRows,
                CompletionPassMs = completionPassMs,
                CompletionCompactedGroups = completionGroups,
                CompletionRemovedPartitions = completionRemoved,
                FilesAfter = null,
            };

        if (!keepData)
        {
            TryDeleteDirectory(dataDirectory);
        }

        if (failureEvents > 0)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Workload {spec.Name}: observed {failureEvents} MetricsDuck warning/error event(s)."));
        }

        if (!rows.Match)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Workload {spec.Name}: row count mismatch. points={rows.Points}/{rows.ExpectedPoints}, histograms={rows.Histograms}/{rows.ExpectedHistograms}, exemplars={rows.Exemplars} (min {rows.MinimumExemplars})."));
        }

        return new ScenarioResult
        {
            Scenario = spec.Name,
            Description = spec.Description,
            Configuration = configuration,
            Iterations = spec.Iterations,
            ProviderForceFlush = TimingSummary.From(flushSamples),
            ProviderForceFlushSamplesMs = flushSamples,
            ExporterFinalFlushMs = finalFlushMs,
            WallClockMs = Math.Round(wallClock.Elapsed.TotalMilliseconds, 3),
            Profile = profile,
            Rows = rows,
            Files = files,
            ReaderQuery = readerQuery,
            Maintenance = maintenanceEvidence,
            Resources = resourceUsage,
            FailureEvents = failureEvents,
            DataDirectory = keepData ? dataDirectory : null,
        };
    }

    private static void ConfigureResource(ResourceBuilder resource, string scenario)
    {
        _ = resource
            .AddService("metrics-duck-perf", serviceInstanceId: scenario, serviceVersion: "0.1.0")
            .AddAttributes(new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["deployment.environment"] = "perf",
                ["host.name"] = Environment.MachineName,
                ["cloud.region"] = "local",
                ["perf.scenario"] = scenario,
            });
    }

    private static KeyValuePair<string, object?>[] BuildTags(
        int instrumentIndex,
        int seriesIndex,
        int tagCount,
        bool histograms)
    {
        var invariant = CultureInfo.InvariantCulture;
        var tags = new KeyValuePair<string, object?>[tagCount];
        tags[0] = new KeyValuePair<string, object?>("region", string.Create(invariant, $"region-{instrumentIndex % 5}"));
        tags[1] = new KeyValuePair<string, object?>("zone", string.Create(invariant, $"zone-{seriesIndex % 4}"));
        tags[2] = new KeyValuePair<string, object?>("route", string.Create(invariant, $"/{(histograms ? "hist" : "counter")}/{instrumentIndex}/{seriesIndex}"));
        tags[3] = new KeyValuePair<string, object?>("method", (seriesIndex % 2) == 0 ? "GET" : "POST");
        tags[4] = new KeyValuePair<string, object?>("status", (seriesIndex % 3) == 0 ? 500 : 200);
        if (tagCount >= 8)
        {
            tags[5] = new KeyValuePair<string, object?>("pod", string.Create(invariant, $"pod-{instrumentIndex}-{seriesIndex % 50}"));
            tags[6] = new KeyValuePair<string, object?>("shard", seriesIndex % 17);
            tags[7] = new KeyValuePair<string, object?>("tier", string.Create(invariant, $"tier-{seriesIndex % 3}"));
        }

        return tags;
    }

    private static Dictionary<string, object?> BuildConfiguration(
        WorkloadSpec spec,
        CopyExperimentArm arm,
        DuckDbMetricExporterOptions options,
        WorkloadOverrides overrides)
    {
        var configuration = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["measurementSource"] = "MeterProvider.ForceFlush() per iteration; reader interval is not exercised",
            ["temporality"] = "Delta",
            ["iterations"] = spec.Iterations,
            ["counterInstruments"] = spec.CounterInstruments,
            ["seriesPerCounter"] = spec.SeriesPerCounter,
            ["counterSeriesTotal"] = spec.CounterInstruments * spec.SeriesPerCounter,
            ["histogramInstruments"] = spec.HistogramInstruments,
            ["seriesPerHistogram"] = spec.SeriesPerHistogram,
            ["histogramSeriesTotal"] = spec.HistogramInstruments * spec.SeriesPerHistogram,
            ["tagsPerSeries"] = spec.TagsPerSeries,
            ["includeExemplars"] = true,
            ["exemplarFilter"] = spec.Exemplars ? "AlwaysOn" : "AlwaysOff",
            ["partitionByHour"] = options.PartitionByHour,
            ["flushAgeMs"] = (long)options.FlushAge.TotalMilliseconds,
            ["flushRowThreshold"] = options.FlushRowThreshold,
            ["flushByteThreshold"] = options.FlushByteThreshold,
            ["maxStagedRows"] = options.MaxStagedRows,
            ["maxStagedBytes"] = options.MaxStagedBytes,
            ["enableBackgroundMaintenance"] = options.EnableBackgroundMaintenance,
            ["readerExportIntervalMs"] = 3_600_000,
        };
        CopyExperimentArms.AddConfiguration(configuration, arm);
        overrides.AddConfiguration(configuration);
        return configuration;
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

    private sealed record CounterSeries(Counter<long> Instrument, KeyValuePair<string, object?>[] Tags);

    private sealed record HistogramSeries(Histogram<double> Instrument, KeyValuePair<string, object?>[] Tags, double Value);
}
