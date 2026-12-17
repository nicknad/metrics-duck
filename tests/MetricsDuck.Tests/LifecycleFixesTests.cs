using System.Diagnostics;
using MetricsDuck;
using MetricsDuck.Internal;

namespace MetricsDuck.Tests;

public sealed class LifecycleFixesTests
{
    [Fact]
    public async Task Store_TryFlushAndDispose_HonorsTimeout_ThenFinalizesAtomically()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.Zero,
            FlushRowThreshold = 1_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 2_000,
            EnableBackgroundMaintenance = false,
        };

        var now = DateTimeOffset.UtcNow;
        var batch = CreateBatch(1, now);
        using var store = new DuckDbMetricStore(options);

        Task<StageStatus> blockedStage;
        lock (store.FileGate)
        {
            blockedStage = Task.Run(() => store.StageAndMaybeFlush(batch, now));

            // Spin until the staged task holds the store lock and is waiting for fileGate.
            var spinDeadline = DateTime.UtcNow.AddSeconds(5);
            while (DateTime.UtcNow < spinDeadline && store.TryFlush(0))
            {
                Thread.Yield();
            }

            Assert.False(store.TryFlush(0));

            var flushWatch = Stopwatch.StartNew();
            Assert.False(store.TryFlush(25));
            Assert.True(flushWatch.ElapsedMilliseconds >= 10, $"TryFlush returned after only {flushWatch.ElapsedMilliseconds} ms.");

            var disposeWatch = Stopwatch.StartNew();
            Assert.False(store.TryFlushAndDispose(40, out var completed));
            Assert.False(completed);
            Assert.True(disposeWatch.ElapsedMilliseconds >= 20, $"TryFlushAndDispose returned after only {disposeWatch.ElapsedMilliseconds} ms.");
        }

        Assert.Equal(StageStatus.Success, await blockedStage.WaitAsync(TimeSpan.FromSeconds(10)));

        // The blocked export completed its flush; a later finalization completes and closes staging.
        await using (var reader = TestDb.OpenInMemory())
        {
            Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
        }

        Assert.True(store.TryFlushAndDispose(Timeout.Infinite, out var finalized));
        Assert.True(finalized);
        Assert.Throws<ObjectDisposedException>(() => store.StageAndMaybeFlush(batch, now));
    }

    [Fact]
    public async Task Store_FlushAndDispose_IsAtomicWithConcurrentStaging()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 1_000_000,
            EnableBackgroundMaintenance = false,
        };

        var now = DateTimeOffset.UtcNow;
        using var store = new DuckDbMetricStore(options);

        const int workerCount = 4;
        var accepted = 0;
#pragma warning disable IDISP013 // All workers are awaited before this using scope exits and disposes the barrier.
        using var barrier = new Barrier(workerCount + 1);

        var workers = Enumerable.Range(0, workerCount)
            .Select(worker => Task.Run(() =>
            {
                barrier.SignalAndWait();
                for (var i = 0; i < 2_000; i++)
                {
                    try
                    {
                        if (store.StageAndMaybeFlush(CreateBatch(1, now), now) == StageStatus.Success)
                        {
                            Interlocked.Increment(ref accepted);
                        }
                    }
                    catch (ObjectDisposedException)
                    {
                        break;
                    }
                }
            }))
            .ToArray();

        barrier.SignalAndWait();

        var spin = Stopwatch.StartNew();
        while (Volatile.Read(ref accepted) < 20 && spin.ElapsedMilliseconds < 5_000)
        {
            Thread.Yield();
        }

        Assert.True(store.TryFlushAndDispose(Timeout.Infinite, out var completed));
        Assert.True(completed);
        await Task.WhenAll(workers);
#pragma warning restore IDISP013

        var acceptedRows = Volatile.Read(ref accepted);
        Assert.True(acceptedRows > 0);

        // Every batch that reported Success before/around disposal must be in Parquet; no batch may
        // report Success and then be discarded by disposal.
        await using var reader = TestDb.OpenInMemory();
        var storedRows = TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}");
        Assert.Equal(acceptedRows, storedRows);

        Assert.Throws<ObjectDisposedException>(() => store.StageAndMaybeFlush(CreateBatch(1, now), now));
    }

    private static MetricBatch CreateBatch(int rows, DateTimeOffset timestamp)
    {
        var batch = new MetricBatch();
        for (var i = 0; i < rows; i++)
        {
            batch.Add(new MetricPointRecord(
                timestamp,
                "lifecycle.metric",
                MetricUnit: null,
                "LongSum",
                "Cumulative",
                1.0,
                Array.Empty<string>(),
                Array.Empty<string>(),
                Array.Empty<string>(),
                Array.Empty<string>(),
                IsOverflow: false));
        }

        return batch;
    }
}
