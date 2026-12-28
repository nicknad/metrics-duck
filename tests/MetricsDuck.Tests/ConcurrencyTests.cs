using System.Diagnostics.Metrics;
using MetricsDuck;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

public sealed class ConcurrencyTests
{
    [Fact]
    public async Task ConcurrentExportsAndForceFlushes_AreThreadSafe_AndLoseNoDeltaMeasurements()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 6,
            MaxStagedRows = 100,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("concurrency");

        // A short periodic interval makes Export run continuously while other threads call ForceFlush.
#pragma warning disable IDISP001 // The reader is owned by the meter provider after TestProvider.Build attaches it via AddReader.
        var reader = new PeriodicExportingMetricReader(exporter, exportIntervalMilliseconds: 20, exportTimeoutMilliseconds: 5_000)
        {
            TemporalityPreference = MetricReaderTemporalityPreference.Delta,
        };
#pragma warning restore IDISP001

        using var provider = TestProvider.Build(meterName, reader);
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.concurrent_counter");

        const int workerCount = 6;
        const int incrementsPerWorker = 250;
        const int expectedTotal = workerCount * incrementsPerWorker;

        // Pre-create every series before the periodic reader starts collecting so the
        // delta reader is not racing first-use MetricPoint creation while verifying
        // the exporter's concurrent Export/ForceFlush behavior.
        for (var worker = 0; worker < workerCount; worker++)
        {
            counter.Add(0, new KeyValuePair<string, object?>("worker", worker));
        }

#pragma warning disable IDISP013 // All background tasks are awaited after cancellation before this using scope exits.
        using var cancellation = new CancellationTokenSource();

        var flushTasks = Enumerable.Range(0, 3)
            .Select(_ => Task.Run(async () =>
            {
                while (!cancellation.IsCancellationRequested)
                {
                    exporter.ForceFlush();
                    try
                    {
                        await Task.Delay(1, cancellation.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            }))
            .ToArray();

        var workerTasks = Enumerable.Range(0, workerCount)
            .Select(worker => Task.Run(() =>
            {
                for (var i = 0; i < incrementsPerWorker; i++)
                {
                    counter.Add(1, new KeyValuePair<string, object?>("worker", worker));
                    if (i % 25 == 0)
                    {
                        Thread.Sleep(5);
                    }
                }
            }))
            .ToArray();

        await Task.WhenAll(workerTasks);

        cancellation.Cancel();
        await Task.WhenAll(flushTasks);
#pragma warning restore IDISP013

        Assert.True(provider.ForceFlush(30_000));
        Assert.True(exporter.ForceFlush());
        Assert.Null(exporter.GetStatus().LastFailure);

        await using var queryConnection = TestDb.OpenInMemory();
        var scan = TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory);
        var row = TestDb.Query(
            queryConnection,
            $"SELECT COALESCE(SUM(value_double), 0), COUNT(*) FROM {scan}").Single();

        Assert.Equal((double)expectedTotal, Convert.ToDouble(row[0], System.Globalization.CultureInfo.InvariantCulture));
        Assert.True(TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory) > 1);

        // No hidden temp files or retired fragments may remain after all writers and flushes stopped.
        var leftovers = Directory.EnumerateFiles(Path.Combine(temp.Path, TestDb.PointsDirectory), "*", SearchOption.AllDirectories)
            .Where(path => Path.GetFileName(path).StartsWith('.') || path.Contains(".trash", StringComparison.OrdinalIgnoreCase))
            .ToArray();
        Assert.Empty(leftovers);
    }
}
