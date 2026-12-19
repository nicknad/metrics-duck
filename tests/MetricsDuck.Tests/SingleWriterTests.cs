using System.Diagnostics.Metrics;
using System.Text.Json;
using MetricsDuck;
using MetricsDuck.Internal;
using OpenTelemetry;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

public sealed class SingleWriterTests
{
    [Fact]
    public void SecondExporter_SameDataDirectory_FailsFast_AndLockReleasesOnDispose()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            RetentionPeriod = TimeSpan.FromDays(1),
            EnableBackgroundMaintenance = false,
        };

        var lockPath = Path.Combine(temp.Path, MetricsDuckSchema.WriterLockFileName);
        var today = DateOnly.FromDateTime(DateTime.UtcNow);
        var expired = Path.Combine(
            temp.Path,
            TestDb.PointsDirectory,
            $"date={today.AddDays(-5):yyyy-MM-dd}");

        using (var first = new DuckDbMetricExporter(options))
        {
            Directory.CreateDirectory(expired);
            File.WriteAllText(Path.Combine(expired, "part-old.parquet"), "dummy");
            Assert.True(File.Exists(lockPath));

#pragma warning disable IDISP004 // Construction is expected to throw before returning a disposable instance.
            var failure = Assert.Throws<IOException>(() =>
            {
                _ = new DuckDbMetricExporter(new DuckDbMetricExporterOptions
                {
                    DataDirectory = temp.Path,
                    RetentionPeriod = TimeSpan.FromDays(1),
                    EnableBackgroundMaintenance = false,
                });
            });
#pragma warning restore IDISP004
            Assert.Contains("already has an active MetricsDuck writer", failure.Message, StringComparison.Ordinal);

            // The rejected writer must fail before startup retention or other maintenance touches the dataset.
            Assert.True(Directory.Exists(expired));
        }

        // The lock file remains as metadata but no longer blocks a new writer after disposal.
        Assert.True(File.Exists(lockPath));
        using (var document = JsonDocument.Parse(File.ReadAllText(lockPath)))
        {
            Assert.Equal(Environment.ProcessId, document.RootElement.GetProperty("process_id").GetInt32());
            Assert.False(string.IsNullOrWhiteSpace(document.RootElement.GetProperty("machine_name").GetString()));
            Assert.True(document.RootElement.TryGetProperty("started_at_utc", out _));
        }

        using var replacement = new DuckDbMetricExporter(options);
        Assert.True(File.Exists(lockPath));
    }

    [Fact]
    public void SecondStore_SameDataDirectory_FailsFast_AndReleasesOnDispose()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            EnableBackgroundMaintenance = false,
        };

        using (var first = new DuckDbMetricStore(options))
        {
#pragma warning disable IDISP004 // Construction is expected to throw before returning a disposable instance.
            var failure = Assert.Throws<IOException>(() =>
            {
                _ = new DuckDbMetricStore(options);
            });
#pragma warning restore IDISP004
            Assert.Contains("already has an active MetricsDuck writer", failure.Message, StringComparison.Ordinal);
        }

        using var replacement = new DuckDbMetricStore(options);
        Assert.True(File.Exists(Path.Combine(temp.Path, MetricsDuckSchema.WriterLockFileName)));
    }

    [Fact]
    public void FailedShutdown_KeepsWriterLock_UntilDisposeReleasesIt()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("writer-lock-shutdown");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.writer_lock_shutdown").Add(1);
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, exporter.GetStatus().StagedRows);

        Assert.False(exporter.Shutdown(0));

#pragma warning disable IDISP004 // Construction is expected to throw while the first writer still holds the lock.
        _ = Assert.Throws<IOException>(() => _ = new DuckDbMetricExporter(options));
#pragma warning restore IDISP004

#pragma warning disable IDISP017 // Explicit disposal is the action that releases the writer lock.
        exporter.Dispose();
#pragma warning restore IDISP017

        using var replacement = new DuckDbMetricExporter(options);
    }
}
