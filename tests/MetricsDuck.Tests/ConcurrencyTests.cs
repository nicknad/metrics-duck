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

        // The long interval prevents background collects: collections happen only at the
        // between-burst provider.ForceFlush calls below, while worker adds are quiesced.
        // Recording measurements concurrently with a delta snapshot races the SDK's
        // snapshot/reclaim path and can lose increments even though the exporter drops
        // nothing. Export-vs-ForceFlush concurrency is still exercised because each
        // collect runs Export (including threshold flushes) while the flush tasks call
        // exporter.ForceFlush().
#pragma warning disable IDISP001 // The reader is owned by the meter provider after TestProvider.Build attaches it via AddReader.
        var reader = TestProvider.LongIntervalReader(exporter, MetricReaderTemporalityPreference.Delta);
#pragma warning restore IDISP001

        using var provider = TestProvider.Build(meterName, reader);
        using var meter = new Meter(meterName);
        var counter = meter.CreateCounter<long>("test.concurrent_counter");

        const int workerCount = 6;
        const int incrementsPerWorker = 250;
        const int incrementsPerBurstPerWorker = 25;
        const int burstCount = incrementsPerWorker / incrementsPerBurstPerWorker;
        const int burstTotal = workerCount * incrementsPerBurstPerWorker;
        const int expectedTotal = workerCount * incrementsPerWorker;

        // Pre-create every series before the first collect so the delta reader is not
        // racing first-use MetricPoint creation while verifying the exporter's
        // concurrent Export/ForceFlush behavior.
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

        var completedAdds = 0;
        var activeBurst = -1;

        var workerTasks = Enumerable.Range(0, workerCount)
            .Select(worker => Task.Run(() =>
            {
                for (var burst = 0; burst < burstCount; burst++)
                {
                    if (!SpinWait.SpinUntil(() => Volatile.Read(ref activeBurst) == burst, TimeSpan.FromSeconds(30)))
                    {
                        throw new InvalidOperationException($"Burst {burst} was never activated for worker {worker}.");
                    }

                    for (var i = 0; i < incrementsPerBurstPerWorker; i++)
                    {
                        counter.Add(1, new KeyValuePair<string, object?>("worker", worker));
                        Interlocked.Increment(ref completedAdds);
                    }

                    if (!SpinWait.SpinUntil(() => Volatile.Read(ref activeBurst) != burst, TimeSpan.FromSeconds(30)))
                    {
                        throw new InvalidOperationException($"Burst {burst} was never deactivated for worker {worker}.");
                    }
                }
            }))
            .ToArray();

        for (var burst = 0; burst < burstCount; burst++)
        {
            Volatile.Write(ref activeBurst, burst);
            var burstTarget = (burst + 1) * burstTotal;
            Assert.True(
                SpinWait.SpinUntil(() => Volatile.Read(ref completedAdds) >= burstTarget, TimeSpan.FromSeconds(30)),
                $"Burst {burst} adds did not complete.");
            Volatile.Write(ref activeBurst, -1);

            // Adds are quiesced here: every worker has finished its burst quota and is
            // waiting for the next burst activation, so this delta collect cannot race
            // a concurrent Add.
            Assert.True(provider.ForceFlush(30_000));
        }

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
