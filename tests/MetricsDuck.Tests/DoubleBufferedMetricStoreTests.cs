using MetricsDuck.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

#pragma warning disable xUnit1031 // Blocking task waits are intentional: the test thread owns the file-gate Monitor and must release it on the same thread, so the tests stay synchronous.

namespace MetricsDuck.Tests;

public sealed class DoubleBufferedMetricStoreTests
{
    [Fact]
    public void TryFlushAndDispose_InfiniteDeadline_WaitsForPendingFlush()
    {
        using var directory = new TempDirectory();
        using var writerLock = DataDirectoryWriterLock.Acquire(directory.Path);
        using var store = CreateStore(directory.Path, writerLock);

        var gateHeld = false;
        Monitor.Enter(store.FileGate);
        gateHeld = true;
        try
        {
            // Threshold staging seals the active child; the worker's flush blocks on the
            // file gate held by this thread, so a sealed buffer stays pending.
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));

            var flushTask = Task.Run(() =>
            {
                var ok = store.TryFlushAndDispose(Timeout.Infinite, out var completed);
                return (ok, completed);
            });

            Assert.False(
                flushTask.Wait(TimeSpan.FromMilliseconds(500)),
                "Infinite-deadline flush returned immediately instead of waiting for the pending buffer.");

            Monitor.Exit(store.FileGate);
            gateHeld = false;

            Assert.True(flushTask.Wait(TimeSpan.FromSeconds(10)));
            Assert.True(flushTask.Result.ok);
            Assert.True(flushTask.Result.completed);
        }
        finally
        {
            if (gateHeld)
            {
                Monitor.Exit(store.FileGate);
            }
        }
    }

    [Fact]
    public void Dispose_DrainsWorker_BeforeReturning()
    {
        using var directory = new TempDirectory();
        using var writerLock = DataDirectoryWriterLock.Acquire(directory.Path);
        using var store = CreateStore(directory.Path, writerLock);

        var gateHeld = false;
        Monitor.Enter(store.FileGate);
        gateHeld = true;
        try
        {
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));

            var disposeTask = Task.Run(() => store.Dispose());

            Assert.False(
                disposeTask.Wait(TimeSpan.FromMilliseconds(500)),
                "Dispose returned while the sealed-buffer flush was still blocked.");

            Monitor.Exit(store.FileGate);
            gateHeld = false;

            Assert.True(disposeTask.Wait(TimeSpan.FromSeconds(10)));
            Assert.True(store.IsDisposed);
            Assert.True(TestDb.CountParquetFiles(directory.Path, TestDb.PointsDirectory) >= 1);
        }
        finally
        {
            if (gateHeld)
            {
                Monitor.Exit(store.FileGate);
            }
        }
    }

    [Fact]
    public void WorkerFlushFailure_RetainsRowsForTerminalAccounting()
    {
        using var directory = new TempDirectory();

        // Block flush publication: the table path exists as a file, so creating the
        // partition directory underneath it fails in the background worker.
        File.WriteAllText(Path.Combine(directory.Path, TestDb.PointsDirectory), "blocked");

        using var writerLock = DataDirectoryWriterLock.Acquire(directory.Path);
        using var store = CreateStore(directory.Path, writerLock);

        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));

        WaitUntil(() => store.IsFaulted, "worker failure was not latched.");

        store.CloseForTerminalDispose(out var stagedRows, out _, out var storeFaulted);

        Assert.Equal(10, stagedRows);
        Assert.True(storeFaulted);
    }

    [Fact]
    public void TryFlush_PendingTimeout_RecordsFailure()
    {
        using var directory = new TempDirectory();
        using var writerLock = DataDirectoryWriterLock.Acquire(directory.Path);
        using var store = CreateStore(directory.Path, writerLock);

        var gateHeld = false;
        Monitor.Enter(store.FileGate);
        gateHeld = true;
        try
        {
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));

            Assert.False(store.TryFlush(200));

            var failure = store.LastFailure;
            Assert.NotNull(failure);
            Assert.Equal("TryFlush", failure.Operation);
        }
        finally
        {
            if (gateHeld)
            {
                Monitor.Exit(store.FileGate);
            }
        }
    }

    [Fact]
    public void Stage_GlobalRowBound_IncludesPendingSealedBuffers()
    {
        using var directory = new TempDirectory();
        using var writerLock = DataDirectoryWriterLock.Acquire(directory.Path);
        using var store = CreateStore(directory.Path, writerLock, options =>
        {
            options.FlushRowThreshold = 10;
            options.MaxStagedRows = 25;
        });

        var gateHeld = false;
        Monitor.Enter(store.FileGate);
        gateHeld = true;
        try
        {
            // Each 10-row batch hits the flush threshold and seals; the worker cannot
            // drain while this thread holds the file gate, so sealed rows stay pending.
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));

            // 20 pending + 10 incoming exceeds the global 25-row bound even though the
            // fresh active child alone has capacity.
            Assert.Equal(StageStatus.Backpressure, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));
        }
        finally
        {
            if (gateHeld)
            {
                Monitor.Exit(store.FileGate);
            }
        }
    }

    [Fact]
    public void Stage_GlobalByteBound_IncludesPendingSealedBuffers()
    {
        using var directory = new TempDirectory();
        using var writerLock = DataDirectoryWriterLock.Acquire(directory.Path);

        var batchBytes = BuildBatch(10).EstimatedBytes;
        using var store = CreateStore(directory.Path, writerLock, options =>
        {
            options.FlushRowThreshold = 1_000;
            options.MaxStagedRows = 100_000;
            options.MaxStagedBytes = batchBytes * 2;
        });

        var gateHeld = false;
        Monitor.Enter(store.FileGate);
        gateHeld = true;
        try
        {
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));

            // Two batches staged (sealed on the third attempt), a third would exceed the
            // global byte bound.
            Assert.Equal(StageStatus.Backpressure, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));
        }
        finally
        {
            if (gateHeld)
            {
                Monitor.Exit(store.FileGate);
            }
        }
    }

    [Fact]
    public void Stage_PendingSealedCountCap_AppliesBackpressure()
    {
        using var directory = new TempDirectory();
        using var writerLock = DataDirectoryWriterLock.Acquire(directory.Path);
        using var store = CreateStore(directory.Path, writerLock, options =>
        {
            options.FlushRowThreshold = 1;
        });

        var gateHeld = false;
        Monitor.Enter(store.FileGate);
        gateHeld = true;
        try
        {
            // Each 1-row batch seals immediately; the worker cannot drain while this
            // thread holds the file gate. Backpressure must arrive by sealed-store
            // count long before the row cap.
            var statuses = new List<StageStatus>();
            for (var i = 0; i < 16 && (statuses.Count == 0 || statuses[^1] == StageStatus.Success); i++)
            {
                statuses.Add(store.StageAndMaybeFlush(BuildBatch(1), DateTimeOffset.UtcNow));
            }

            Assert.Contains(StageStatus.Backpressure, statuses);
            Assert.True(statuses.Count <= 16);
        }
        finally
        {
            if (gateHeld)
            {
                Monitor.Exit(store.FileGate);
            }
        }
    }

    [Fact]
    public void TryFlush_ThrowingLogger_PendingTimeoutReturnsFalseInsteadOfThrowing()
    {
        using var directory = new TempDirectory();
        using var writerLock = DataDirectoryWriterLock.Acquire(directory.Path);
        using var store = CreateStore(directory.Path, writerLock, logger: ThrowingLogger.Instance);

        var gateHeld = false;
        Monitor.Enter(store.FileGate);
        gateHeld = true;
        try
        {
            Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(BuildBatch(10), DateTimeOffset.UtcNow));

            Assert.False(store.TryFlush(200));

            var failure = store.LastFailure;
            Assert.NotNull(failure);
            Assert.Equal("TryFlush", failure.Operation);
        }
        finally
        {
            if (gateHeld)
            {
                Monitor.Exit(store.FileGate);
            }
        }
    }

    private sealed class ThrowingLogger : ILogger
    {
        public static readonly ThrowingLogger Instance = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            throw new InvalidOperationException("Logger failure injected by test.");
        }
    }

    private static DoubleBufferedMetricStore CreateStore(string dataDirectory, DataDirectoryWriterLock writerLock, Action<DuckDbMetricExporterOptions>? configure = null, ILogger? logger = null)
    {
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = dataDirectory,
            FlushAge = TimeSpan.FromMinutes(10),
            FlushRowThreshold = 10,
            FlushByteThreshold = 0,
            IncludeExemplars = false,
            EnableBackgroundMaintenance = false,
        };
        configure?.Invoke(options);
        return new DoubleBufferedMetricStore(options, logger ?? NullLogger.Instance, writerLock);
    }

    private static MetricBatch BuildBatch(int rows)
    {
        var batch = new MetricBatch();
        var timestamp = new DateTimeOffset(2026, 12, 28, 10, 0, 0, TimeSpan.Zero);
        for (var i = 0; i < rows; i++)
        {
            batch.Add(new MetricPointRecord(
                timestamp,
                "test.counter",
                MetricUnit: null,
                "DoubleSum",
                "Cumulative",
                Value: 1.0,
                AttributeKeys: [],
                AttributeValues: [],
                ResourceKeys: [],
                ResourceValues: [],
                IsOverflow: false));
        }

        return batch;
    }

    private static void WaitUntil(Func<bool> condition, string message)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            Thread.Sleep(25);
        }

        Assert.Fail(message);
    }
}
