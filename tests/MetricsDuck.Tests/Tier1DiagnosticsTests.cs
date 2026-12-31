using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

[Collection("MetricsDuckEventSource")]
public sealed class Tier1DiagnosticsTests
{
    [Fact]
    public void Construction_LogsEffectiveConfigurationOnce_WithAbsoluteDataDirectory()
    {
        var relativeDirectory = Path.Combine("tier1-relative", Guid.NewGuid().ToString("N"));
        var absoluteDirectory = Path.GetFullPath(relativeDirectory);
        using var recording = new RecordingLoggerFactory();
        try
        {
            var options = new DuckDbMetricExporterOptions
            {
                DataDirectory = relativeDirectory,
                TemporalityPreference = MetricReaderTemporalityPreference.Delta,
                ExportIntervalMilliseconds = 1234,
                ExportTimeoutMilliseconds = 5678,
                FlushAge = TimeSpan.FromSeconds(42),
                FlushRowThreshold = 111,
                FlushByteThreshold = 2222,
                MaxStagedRows = 3333,
                MaxStagedBytes = 44444,
                PartitionByHour = true,
                IncludeExemplars = false,
                RetentionPeriod = TimeSpan.FromDays(3),
                EnableBackgroundMaintenance = false,
                LoggerFactory = recording,
            };

            using var exporter = new DuckDbMetricExporter(options);

            var startupEntries = recording.Entries
                .Where(entry => entry.Level == LogLevel.Information
                    && entry.Message.Contains("exporter starting", StringComparison.Ordinal))
                .ToArray();
            var entry = Assert.Single(startupEntries);
            Assert.Equal("MetricsDuck", entry.Category);
            Assert.Contains(absoluteDirectory, entry.Message, StringComparison.Ordinal);
            Assert.Contains("temporalityPreference=Delta", entry.Message, StringComparison.Ordinal);
            Assert.Contains("exportIntervalMilliseconds=1234", entry.Message, StringComparison.Ordinal);
            Assert.Contains("exportTimeoutMilliseconds=5678", entry.Message, StringComparison.Ordinal);
            Assert.Contains("flushRowThreshold=111", entry.Message, StringComparison.Ordinal);
            Assert.Contains("maxStagedRows=3333", entry.Message, StringComparison.Ordinal);
            Assert.Contains("partitionByHour=True", entry.Message, StringComparison.Ordinal);
            Assert.Contains("includeExemplars=False", entry.Message, StringComparison.Ordinal);
            Assert.Contains("enableBackgroundMaintenance=False", entry.Message, StringComparison.Ordinal);
            Assert.Equal(1, recording.Entries.Count(entry => entry.Level == LogLevel.Information));
        }
        finally
        {
            DeleteDirectoryBestEffort(absoluteDirectory);
        }
    }

    [Fact]
    public void IdleWarning_EmptyExportsPastWindow_WarnsExactlyOnce_WithMeterNamesAndDataDirectory()
    {
        using var temp = new TempDirectory();
        using var recording = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            TemporalityPreference = MetricReaderTemporalityPreference.Delta,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
            IdleExportWarningWindow = TimeSpan.FromMilliseconds(100),
            LoggerFactory = recording,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("idle");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta));
        using var meter = new Meter(meterName);
        using var listener = new RecordingEventListener();

        meter.CreateCounter<long>("test.idle_counter").Add(1);
        Assert.True(provider.ForceFlush());

        // Empty delta collect starts the idle episode; the next empty collect after the
        // window emits exactly one warning, and further empty collects stay silent.
        Assert.True(provider.ForceFlush());
        Thread.Sleep(300);
        Assert.True(provider.ForceFlush());
        Assert.True(provider.ForceFlush());

        var warnings = recording.Entries
            .Where(entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains("exporter idle", StringComparison.Ordinal))
            .ToArray();
        var warning = Assert.Single(warnings);
        Assert.Contains(temp.Path, warning.Message, StringComparison.Ordinal);
        Assert.Contains("test.idle_counter", warning.Message, StringComparison.Ordinal);
        Assert.Contains("temporality=Delta", warning.Message, StringComparison.Ordinal);

        var idleEvents = listener.Events.Where(e => string.Equals(e.Name, "ExporterIdle", StringComparison.Ordinal)).ToArray();
        var idleEvent = Assert.Single(idleEvents);
        Assert.Equal(temp.Path, idleEvent.Payload["dataDirectory"]);
        Assert.Equal("Delta", idleEvent.Payload["temporality"]);
        Assert.Contains("test.idle_counter", idleEvent.Payload["meterNames"] as string, StringComparison.Ordinal);
    }

    [Fact]
    public void IdleWarning_NonEmptyExportBeforeWindow_Rearms()
    {
        using var temp = new TempDirectory();
        using var recording = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
            IdleExportWarningWindow = TimeSpan.FromMilliseconds(100),
            LoggerFactory = recording,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("idle-rearm");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.idle_rearm");

        Assert.True(provider.ForceFlush());
        counter.Add(1);
        Assert.True(provider.ForceFlush());

        Thread.Sleep(300);
        Assert.True(provider.ForceFlush());
        Assert.DoesNotContain(
            recording.Entries,
            entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains("exporter idle", StringComparison.Ordinal));

        Thread.Sleep(300);
        Assert.True(provider.ForceFlush());
        Assert.Single(
            recording.Entries,
            entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains("exporter idle", StringComparison.Ordinal));
    }

    [Fact]
    public void IdleWarning_DisabledWindow_NeverWarns()
    {
        using var temp = new TempDirectory();
        using var recording = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
            IdleExportWarningWindow = TimeSpan.Zero,
            LoggerFactory = recording,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("idle-disabled");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.idle_disabled");

        Assert.True(provider.ForceFlush());
        Thread.Sleep(250);
        Assert.True(provider.ForceFlush());
        Assert.True(provider.ForceFlush());

        Assert.DoesNotContain(
            recording.Entries,
            entry => entry.Message.Contains("exporter idle", StringComparison.Ordinal));
    }

    [Fact]
    public void IdleWarningWindow_DefaultDerivesFromExportInterval_AndExplicitValuesWin()
    {
        using (var temp = new TempDirectory())
        {
            var options = new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                ExportIntervalMilliseconds = 1_000,
                EnableBackgroundMaintenance = false,
            };
            using var exporter = new DuckDbMetricExporter(options);
            Assert.Equal(TimeSpan.FromMinutes(5), exporter.IdleWarningWindow);
        }

        using (var temp = new TempDirectory())
        {
            var options = new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                ExportIntervalMilliseconds = 3_600_000,
                EnableBackgroundMaintenance = false,
            };
            using var exporter = new DuckDbMetricExporter(options);
            Assert.Equal(TimeSpan.FromHours(20), exporter.IdleWarningWindow);
        }

        using (var temp = new TempDirectory())
        {
            var options = new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                IdleExportWarningWindow = TimeSpan.FromSeconds(7),
                EnableBackgroundMaintenance = false,
            };
            using var exporter = new DuckDbMetricExporter(options);
            Assert.Equal(TimeSpan.FromSeconds(7), exporter.IdleWarningWindow);
        }

        using (var temp = new TempDirectory())
        {
            var options = new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                IdleExportWarningWindow = TimeSpan.Zero,
                EnableBackgroundMaintenance = false,
            };
            using var exporter = new DuckDbMetricExporter(options);
            Assert.Null(exporter.IdleWarningWindow);
        }
    }

    [Fact]
    public void IdleWarningWindow_Negative_Throws()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            IdleExportWarningWindow = TimeSpan.FromSeconds(-1),
        };

        var ex = Assert.Throws<ArgumentOutOfRangeException>(() =>
        {
            using var exporter = new DuckDbMetricExporter(options);
        });
        Assert.Equal("IdleExportWarningWindow", ex.ParamName);
    }

    [Fact]
    public void StuckStaging_PastThreshold_WarnsOncePerEpisode_AndRearmsAfterSuccessfulFlush()
    {
        using var temp = new TempDirectory();
        using var recording = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromSeconds(30),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
            LoggerFactory = recording,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("stuck");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.stuck_counter");
        using var listener = new RecordingEventListener();

        counter.Add(1);
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, exporter.GetStatus().StagedRows);
        var firstEpisodeTicks = exporter.FirstStagedAtTicksSnapshot;
        Assert.True(firstEpisodeTicks > 0);
        var firstStagedAt = new DateTimeOffset(firstEpisodeTicks, TimeSpan.Zero);

        var blocker = WriteFlushBlocker(temp.Path);
        try
        {
            Assert.False(exporter.ForceFlush());

            exporter.CheckStuckStagingWarning(firstStagedAt.AddSeconds(10));
            Assert.DoesNotContain(
                recording.Entries,
                entry => entry.Level == LogLevel.Warning
                    && entry.Message.Contains("staging stuck", StringComparison.Ordinal));

            exporter.CheckStuckStagingWarning(firstStagedAt.AddSeconds(91));
            exporter.CheckStuckStagingWarning(firstStagedAt.AddSeconds(120));
            var warnings = recording.Entries
                .Where(entry => entry.Level == LogLevel.Warning
                    && entry.Message.Contains("staging stuck", StringComparison.Ordinal))
                .ToArray();
            var warning = Assert.Single(warnings);
            Assert.Contains(temp.Path, warning.Message, StringComparison.Ordinal);
            Assert.Contains("stagedRows=1", warning.Message, StringComparison.Ordinal);
            Assert.Contains("thresholdMilliseconds=90000", warning.Message, StringComparison.Ordinal);

            var stuckEvents = listener.Events
                .Where(e => string.Equals(e.Name, "StagingStuck", StringComparison.Ordinal))
                .ToArray();
            var stuckEvent = Assert.Single(stuckEvents);
            Assert.Equal(temp.Path, stuckEvent.Payload["dataDirectory"]);
            Assert.Equal(1L, Assert.IsType<long>(stuckEvent.Payload["stagedRows"]));

            // The warning is diagnostic only: it must not overwrite the recorded flush failure.
            var failure = Assert.IsType<DuckDbMetricFailure>(exporter.GetStatus().LastFailure);
            Assert.Equal("ForceFlush", failure.Operation);
        }
        finally
        {
            File.Delete(blocker);
        }

        Assert.True(exporter.ForceFlush());
        Assert.Equal(0, exporter.GetStatus().StagedRows);
        exporter.CheckStuckStagingWarning(DateTimeOffset.UtcNow);

        counter.Add(1);
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, exporter.GetStatus().StagedRows);
        var secondEpisodeTicks = exporter.FirstStagedAtTicksSnapshot;
        Assert.True(secondEpisodeTicks > firstEpisodeTicks);
        var secondStagedAt = new DateTimeOffset(secondEpisodeTicks, TimeSpan.Zero);

        // The new episode warns again once its staged rows pass the threshold; no flush
        // attempt is needed for the diagnostic to fire on the next lazy check.
        exporter.CheckStuckStagingWarning(secondStagedAt.AddSeconds(91));
        Assert.Equal(
            2,
            recording.Entries.Count(entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains("staging stuck", StringComparison.Ordinal)));
        Assert.True(exporter.ForceFlush());
    }

    [Fact]
    public void StuckStagingThreshold_IsMaxOfTripleFlushAgeAndFlushAgePlusOneMinute()
    {
        using (var temp = new TempDirectory())
        {
            using var exporter = new DuckDbMetricExporter(new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                FlushAge = TimeSpan.FromSeconds(30),
                EnableBackgroundMaintenance = false,
            });
            Assert.Equal(TimeSpan.FromSeconds(90), exporter.StuckStagingThreshold);
        }

        using (var temp = new TempDirectory())
        {
            using var exporter = new DuckDbMetricExporter(new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                FlushAge = TimeSpan.FromHours(1),
                EnableBackgroundMaintenance = false,
            });
            Assert.Equal(TimeSpan.FromHours(3), exporter.StuckStagingThreshold);
        }

        using (var temp = new TempDirectory())
        {
            using var exporter = new DuckDbMetricExporter(new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                FlushAge = TimeSpan.Zero,
                EnableBackgroundMaintenance = false,
            });
            Assert.Equal(TimeSpan.FromMinutes(1), exporter.StuckStagingThreshold);
        }
    }

    private static string WriteFlushBlocker(string dataDirectory)
    {
        var pointsRoot = Path.Combine(dataDirectory, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");
        return blocker;
    }

    [Fact]
    public void EventCounters_IncrementAtOverflowBackpressureAndFlushFailureSites()
    {
        // Counters live on the process-wide MetricsDuck source and other tests run in the
        // same process, so assertions are delta >= the increments this test causes.
        // Classic EventListener does not receive EventCounters payloads on this runtime
        // (counters are delivered over EventPipe/dotnet-counters; probe-verified), so the
        // increments are observed through the source's owned totals, with a listener
        // attached to prove the counting sites do not disturb normal event flow.
        var source = MetricsDuck.Internal.MetricsDuckEventSource.Log;
        var exportsBefore = MetricsDuck.Internal.MetricsDuckCounters.ExportsTotal;
        var rejectedBatchesBefore = MetricsDuck.Internal.MetricsDuckCounters.RejectedBatchesTotal;
        var rejectedRowsBefore = MetricsDuck.Internal.MetricsDuckCounters.RejectedRowsTotal;
        var flushFailuresBefore = MetricsDuck.Internal.MetricsDuckCounters.FlushFailuresTotal;
        var overflowBefore = MetricsDuck.Internal.MetricsDuckCounters.OverflowRowsTotal;
        using var listener = new RecordingEventListener();

        // Overflow: cardinality limit 1 with two tag values yields one overflow row.
        using (var temp = new TempDirectory())
        {
            var options = new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                FlushAge = TimeSpan.FromHours(1),
                FlushRowThreshold = 1_000_000,
                MaxStagedRows = 2_000_000,
                EnableBackgroundMaintenance = false,
            };
            using var exporter = new DuckDbMetricExporter(options);
            var meterName = TestProvider.NewMeterName("counters-overflow");
            using var provider = TestProvider.Build(
                meterName,
                TestProvider.LongIntervalReader(exporter),
                builder => builder.AddView("test.counter_overflow", new MetricStreamConfiguration { CardinalityLimit = 1 }));
            using var meter = new Meter(meterName);
            var counter = meter.CreateCounter<long>("test.counter_overflow");
            counter.Add(1, new KeyValuePair<string, object?>("customer", "a"));
            counter.Add(3, new KeyValuePair<string, object?>("customer", "b"));
            Assert.True(provider.ForceFlush());
        }

        Assert.True(MetricsDuck.Internal.MetricsDuckCounters.OverflowRowsTotal - overflowBefore >= 1);

        // Backpressure: one batch of two rows exceeds a single-row staging cap.
        using (var temp = new TempDirectory())
        {
            var options = new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                FlushAge = TimeSpan.FromHours(1),
                FlushRowThreshold = 1,
                MaxStagedRows = 1,
                FlushByteThreshold = 0,
                EnableBackgroundMaintenance = false,
            };
            using var exporter = new DuckDbMetricExporter(options);
            var meterName = TestProvider.NewMeterName("counters-backpressure");
            using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
            using var meter = new Meter(meterName);
            var counter = meter.CreateCounter<long>("test.counter_backpressure");
            counter.Add(1, new KeyValuePair<string, object?>("route", "/a"));
            counter.Add(1, new KeyValuePair<string, object?>("route", "/b"));
            Assert.False(provider.ForceFlush());
        }

        Assert.True(MetricsDuck.Internal.MetricsDuckCounters.RejectedBatchesTotal - rejectedBatchesBefore >= 1);
        Assert.True(MetricsDuck.Internal.MetricsDuckCounters.RejectedRowsTotal - rejectedRowsBefore >= 2);

        // Flush failure: blocked partition directory makes ForceFlush fail in the store.
        using (var temp = new TempDirectory())
        {
            var options = new DuckDbMetricExporterOptions
            {
                DataDirectory = temp.Path,
                FlushAge = TimeSpan.FromHours(1),
                FlushRowThreshold = 1_000_000,
                MaxStagedRows = 2_000_000,
                EnableBackgroundMaintenance = false,
            };
            using var exporter = new DuckDbMetricExporter(options);
            var meterName = TestProvider.NewMeterName("counters-flush");
            using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
            using var meter = new Meter(meterName);
            meter.CreateCounter<long>("test.counter_flush").Add(1);
            Assert.True(provider.ForceFlush());

            var blocker = WriteFlushBlocker(temp.Path);
            try
            {
                Assert.False(exporter.ForceFlush());
            }
            finally
            {
                File.Delete(blocker);
            }
        }

        Assert.True(MetricsDuck.Internal.MetricsDuckCounters.FlushFailuresTotal - flushFailuresBefore >= 1);
        Assert.True(MetricsDuck.Internal.MetricsDuckCounters.ExportsTotal - exportsBefore >= 3);

        var counterNames = typeof(MetricsDuck.Internal.MetricsDuckEventSource)
            .GetFields(System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
            .Where(field => field.FieldType == typeof(System.Diagnostics.Tracing.EventCounter))
            .Select(field => ((System.Diagnostics.Tracing.EventCounter)field.GetValue(source)!).Name)
            .ToHashSet(StringComparer.Ordinal);
        Assert.Equal(
            new HashSet<string>(StringComparer.Ordinal)
            {
                "exports_total",
                "rejected_batches_total",
                "rejected_rows_total",
                "flush_failures_total",
                "overflow_rows_total",
                "staged_rows",
                "staged_bytes",
            },
            counterNames);
    }

    [Fact]
    public void IdleWarning_EmptyFirstBatchThenMeter_UsesStreamTemporalityAndMeterName()
    {
        using var temp = new TempDirectory();
        using var recording = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            // Deliberately leave the options temporality at its Cumulative default while the
            // reader below uses Delta: the warning must report the actual stream temporality
            // captured from the first non-empty batch, not the options value.
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
            IdleExportWarningWindow = TimeSpan.FromMilliseconds(100),
            LoggerFactory = recording,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("idle-stream-temporality");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta));

        // First collect happens before any instrument exists: it must not freeze an empty
        // meter-name capture.
        Assert.True(provider.ForceFlush());

        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.idle_stream_temporality").Add(1);
        Assert.True(provider.ForceFlush());

        Thread.Sleep(300);
        Assert.True(provider.ForceFlush());
        Thread.Sleep(300);
        Assert.True(provider.ForceFlush());

        var warnings = recording.Entries
            .Where(entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains("exporter idle", StringComparison.Ordinal))
            .ToArray();
        var warning = Assert.Single(warnings);
        Assert.Contains("test.idle_stream_temporality", warning.Message, StringComparison.Ordinal);
        Assert.Contains("temporality=Delta", warning.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void IdleWarning_ThrowingNonEmptyBatch_RearmsIdleEpisode()
    {
        using var temp = new TempDirectory();
        using var recording = new RecordingLoggerFactory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            TemporalityPreference = MetricReaderTemporalityPreference.Delta,
            FlushAge = TimeSpan.Zero,
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
            IdleExportWarningWindow = TimeSpan.FromMilliseconds(300),
            LoggerFactory = recording,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("idle-throw-rearm");
        using var provider = TestProvider.Build(
            meterName,
            TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta));
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.idle_throw_rearm");

        // Deterministic episode ageing: pretend empty exports have been arriving for ten
        // minutes (sleep-based ageing would race DuckDB flush latencies).
        var idleSinceTicks = typeof(DuckDbMetricExporter).GetField(
            "idleSinceTicks",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        Assert.NotNull(idleSinceTicks);
        idleSinceTicks.SetValue(exporter, DateTimeOffset.UtcNow.AddMinutes(-10).UtcTicks);

        counter.Add(1);
        var blocker = WriteFlushBlocker(temp.Path);
        try
        {
            // Non-empty batch whose threshold flush throws: the attempted batch must still
            // rearm the idle episode (as successful/backpressure batches do).
            Assert.False(provider.ForceFlush());
        }
        finally
        {
            File.Delete(blocker);
        }

        // First empty export after the throw starts a fresh episode rather than warning
        // against the aged pre-throw episode.
        Assert.True(provider.ForceFlush());
        Assert.DoesNotContain(
            recording.Entries,
            entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains("exporter idle", StringComparison.Ordinal));

        // Age the new episode artificially and confirm it does warn.
        idleSinceTicks.SetValue(exporter, DateTimeOffset.UtcNow.AddMinutes(-10).UtcTicks);
        Assert.True(provider.ForceFlush());
        Assert.Single(
            recording.Entries,
            entry => entry.Level == LogLevel.Warning
                && entry.Message.Contains("exporter idle", StringComparison.Ordinal));
    }

    private static void DeleteDirectoryBestEffort(string path)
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

    internal sealed class RecordingLoggerFactory : ILoggerFactory, ILoggerProvider
    {
        public ConcurrentQueue<(string Category, LogLevel Level, string Message, Exception? Exception)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName)
        {
            return new RecordingLogger(this, categoryName);
        }

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public void Dispose()
        {
        }

        private sealed class RecordingLogger : ILogger
        {
            private readonly RecordingLoggerFactory owner;
            private readonly string category;

            public RecordingLogger(RecordingLoggerFactory owner, string category)
            {
                this.owner = owner;
                this.category = category;
            }

            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull
            {
                return null;
            }

            public bool IsEnabled(LogLevel logLevel)
            {
                return true;
            }

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                this.owner.Entries.Enqueue((this.category, logLevel, formatter(state, exception), exception));
            }
        }
    }
}
