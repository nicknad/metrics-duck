using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Reflection;
using DuckDB.NET.Data;
using MetricsDuck;
using MetricsDuck.Internal;
using OpenTelemetry;
using OpenTelemetry.Metrics;

namespace MetricsDuck.Tests;

[Collection("MetricsDuckEventSource")]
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

    [Fact]
    public void DuckDbSql_CancellationInterruptsRunningQuery_AndConnectionRemainsUsable()
    {
        using var connection = TestDb.OpenInMemory();
        using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        var watch = Stopwatch.StartNew();
        Assert.Throws<OperationCanceledException>(() =>
            DuckDbSql.ExecuteScalarInt64(
                connection,
                "SELECT CAST(sum(sqrt(i::DOUBLE)) AS BIGINT) FROM range(5000000000) t(i)",
                cancellation.Token));
        watch.Stop();

        Assert.True(watch.ElapsedMilliseconds < 5_000, $"Cancellation took {watch.ElapsedMilliseconds} ms.");
        Assert.Equal(42L, DuckDbSql.ExecuteScalarInt64(connection, "SELECT 42"));
    }

    [Fact]
    public void DuckDbSql_CancellationAroundExecution_ThrowsOce_AndConnectionRemainsUsable()
    {
        using var connection = new CancellationProbeConnection();

        using (var cancellation = new CancellationTokenSource())
        {
            connection.OnCreateCommand = cancellation.Cancel;
            var thrown = Assert.Throws<OperationCanceledException>(
                () => DuckDbSql.Execute(connection, "SELECT 1", cancellation.Token));
            Assert.Equal(cancellation.Token, thrown.CancellationToken);
            Assert.NotNull(connection.LastCommand);
            Assert.Equal(0, connection.LastCommand!.ExecuteNonQueryCalls);
            Assert.True(connection.LastCommand.CancelCalls > 0);
            connection.OnCreateCommand = null;
        }

        Assert.Equal(42L, DuckDbSql.ExecuteScalarInt64(connection, "SELECT 42"));

        using (var cancellation = new CancellationTokenSource())
        {
            var command = new CancellationProbeCommand(connection)
            {
                OnExecuteNonQuery = cancellation.Cancel,
            };
            connection.NextCommand = command;
            var thrown = Assert.Throws<OperationCanceledException>(
                () => DuckDbSql.Execute(connection, "SELECT 1", cancellation.Token));
            Assert.Equal(cancellation.Token, thrown.CancellationToken);
            Assert.Equal(1, command.ExecuteNonQueryCalls);
            Assert.Equal(0, command.ExecuteScalarCalls);
        }

        Assert.Equal(42L, DuckDbSql.ExecuteScalarInt64(connection, "SELECT 42"));

        using (var cancellation = new CancellationTokenSource())
        {
            var command = new CancellationProbeCommand(connection)
            {
                OnExecuteScalar = cancellation.Cancel,
            };
            connection.NextCommand = command;
            var thrown = Assert.Throws<OperationCanceledException>(
                () => DuckDbSql.ExecuteScalarInt64(connection, "SELECT 1", cancellation.Token));
            Assert.Equal(cancellation.Token, thrown.CancellationToken);
            Assert.Equal(1, command.ExecuteScalarCalls);
            Assert.Equal(0, command.ExecuteNonQueryCalls);
        }

        Assert.Equal(42L, DuckDbSql.ExecuteScalarInt64(connection, "SELECT 42"));
    }

    [Fact]
    public async Task Store_FlushTimeouts_PreserveStagedRowsForRetry()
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
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(50_000, now), now));
        Assert.Equal(50_000, store.StagedRowCount);

        // Hold the file gate on a dedicated thread so the 1 ms timeouts deterministically fail
        // at file-publication entry instead of racing the 50k-row COPY duration.
        using var gateEntered = new ManualResetEventSlim();
        using var releaseGate = new ManualResetEventSlim();
        var gateHolder = new Thread(() =>
        {
            Monitor.Enter(store.FileGate);
            try
            {
                gateEntered.Set();
                releaseGate.Wait();
            }
            finally
            {
                Monitor.Exit(store.FileGate);
            }
        })
        {
            IsBackground = true,
        };
        gateHolder.Start();
        Assert.True(gateEntered.Wait(TimeSpan.FromSeconds(5)));

        bool completed;
        try
        {
            Assert.False(store.TryFlush(1));
            Assert.Equal(50_000, store.StagedRowCount);
            Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

            Assert.False(store.TryFlushAndDispose(1, out completed));
            Assert.False(completed);
            Assert.Equal(50_000, store.StagedRowCount);
            Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        }
        finally
        {
            releaseGate.Set();
            Assert.True(gateHolder.Join(TimeSpan.FromSeconds(5)));
        }

        // A later unlimited call retries from the intact staging table and succeeds.
        Assert.True(store.TryFlushAndDispose(Timeout.Infinite, out completed));
        Assert.True(completed);
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(50_000L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));

        var leftovers = Directory.EnumerateFiles(
            Path.Combine(temp.Path, TestDb.PointsDirectory),
            "*.tmp",
            SearchOption.AllDirectories).ToArray();
        Assert.Empty(leftovers);
    }

    [Fact]
    public async Task Store_PublishRollbackDeleteFailure_DiscardsCommittedPartitionRowsForRetry()
    {
        if (!OperatingSystem.IsWindows())
        {
            // A read-only file blocks File.Delete on Windows; other platforms permit deleting it.
            return;
        }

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

        var stagedAt = DateTimeOffset.UtcNow;
        var firstTimestamp = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        var secondTimestamp = firstTimestamp.AddDays(1);
        using var store = new DuckDbMetricStore(options);
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(1, firstTimestamp), stagedAt));
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(2, secondTimestamp), stagedAt));
        var stagedBytes = store.StagedBytes;
        Assert.Equal(3, store.StagedRowCount);

        var movingTemp = Path.Combine(temp.Path, "moving-first.tmp");
        var survivingFinal = Path.Combine(temp.Path, "committed-first.parquet");
        File.WriteAllText(movingTemp, "parquet placeholder");
        File.SetAttributes(movingTemp, FileAttributes.ReadOnly);

        try
        {
            var stagedFileType = typeof(DuckDbMetricStore).GetNestedType("StagedFile", BindingFlags.NonPublic);
            Assert.NotNull(stagedFileType);
            var createStagedFile = (Func<PartitionKey, string, string, object>)((partition, tempPath, finalPath) =>
                Activator.CreateInstance(
                    stagedFileType,
                    BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
                    binder: null,
                    args: [partition, tempPath, finalPath],
                    culture: null)!);

            var firstPartition = new PartitionKey(
                MetricTable.MetricPoints,
                DateOnly.FromDateTime(firstTimestamp.UtcDateTime),
                Hour: null);
            var secondPartition = new PartitionKey(
                MetricTable.MetricPoints,
                DateOnly.FromDateTime(secondTimestamp.UtcDateTime),
                Hour: null);
            Array pending = Array.CreateInstance(stagedFileType, 2);
            pending.SetValue(createStagedFile(firstPartition, movingTemp, survivingFinal), 0);
            pending.SetValue(
                createStagedFile(secondPartition, Path.Combine(temp.Path, "missing-second.tmp"), Path.Combine(temp.Path, "unpublished-second.parquet")),
                1);
            var pendingList = Activator.CreateInstance(typeof(List<>).MakeGenericType(stagedFileType), [pending]);
            Assert.NotNull(pendingList);

            var publish = typeof(DuckDbMetricStore).GetMethod("PublishAndResetLocked", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(publish);

            // The first final cannot be rolled back because its read-only file cannot be deleted. The
            // second move fails, so the first partition stays committed and must not be republished.
            var thrown = Assert.Throws<TargetInvocationException>(() => publish.Invoke(store, [pendingList]));
            Assert.IsAssignableFrom<IOException>(thrown.InnerException);
            Assert.True(File.Exists(survivingFinal));
            Assert.Equal(2, store.StagedRowCount);
            Assert.InRange(store.StagedBytes, 1, stagedBytes - 1);

            // A retry publishes only the unpublished partition; the committed partition is not duplicated.
            store.Flush();
            Assert.Equal(0, store.StagedRowCount);
            Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

            await using var reader = TestDb.OpenInMemory();
            Assert.Equal(2L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
        }
        finally
        {
            foreach (var path in new[] { movingTemp, survivingFinal })
            {
                if (File.Exists(path))
                {
                    File.SetAttributes(path, FileAttributes.Normal);
                    File.Delete(path);
                }
            }
        }
    }

    [Fact]
    public async Task Store_TryFlushAndDispose_OnIoFailure_KeepsStagingForRetry()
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
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(3, now), now));
        Assert.Equal(3, store.StagedRowCount);

        // A regular file where the partition directory must be created forces a non-cancellation I/O failure.
        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(now.UtcDateTime);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");

        Assert.False(store.TryFlushAndDispose(Timeout.Infinite, out var completed));
        Assert.False(completed);
        Assert.Equal(3, store.StagedRowCount);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        File.Delete(blocker);

        // The failed finalization left staging open; a later call publishes the preserved rows.
        Assert.True(store.TryFlushAndDispose(Timeout.Infinite, out completed));
        Assert.True(completed);
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(3L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public async Task Exporter_ForceFlush_WithExpiredDeadline_PreservesRowsForRetry()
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
        var meterName = TestProvider.NewMeterName("force-flush-timeout");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.force_flush_timeout").Add(1);

        Assert.True(provider.ForceFlush());
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // A zero-duration scope expires before the staged COPY can be published.
        Assert.False(exporter.ForceFlush(0));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        Assert.True(exporter.ForceFlush());
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public async Task Exporter_Shutdown_WithExpiredDeadline_ReturnsFalse_ThenDisposeFlushesStagedRows()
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
        var meterName = TestProvider.NewMeterName("shutdown-timeout");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.shutdown_timeout").Add(1);

        Assert.True(provider.ForceFlush());
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        Assert.False(exporter.Shutdown(0));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // Dispose has an infinite deadline and retries the interrupted final flush.
#pragma warning disable IDISP017 // Explicit Dispose is the retry action under test; the using scope later calls the idempotent Dispose again.
        exporter.Dispose();
#pragma warning restore IDISP017
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public async Task Exporter_SecondShutdown_IsNoOp_LeavesStagingOpen_ThenDisposeFlushesStagedRows()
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
        var meterName = TestProvider.NewMeterName("second-shutdown");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.second_shutdown").Add(1);

        Assert.True(provider.ForceFlush());
        Assert.Equal(1, exporter.StagedRowCount);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // A zero-duration first Shutdown consumes OpenTelemetry's one-shot guard and times out.
        Assert.False(exporter.Shutdown(0));
        Assert.False(exporter.StoreFinalized);
        Assert.Equal(1, exporter.StagedRowCount);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // Repeated public Shutdown is a no-op returning false per BaseExporter<T>.Shutdown.
        Assert.False(exporter.Shutdown(Timeout.Infinite));
        Assert.False(exporter.StoreFinalized);
        Assert.False(exporter.StoreDisposed);
        Assert.Equal(1, exporter.StagedRowCount);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // Dispose retries the interrupted final flush and publishes the preserved row.
#pragma warning disable IDISP016 // Explicit Dispose is the retry action under test; finalized state is inspected below.
#pragma warning disable IDISP017 // Explicit Dispose is the retry action under test; the using scope later calls the idempotent Dispose again.
        exporter.Dispose();
#pragma warning restore IDISP017
#pragma warning restore IDISP016
#pragma warning disable IDISP016 // Finalized state and staged counts are inspected after explicit disposal.
        Assert.True(exporter.StoreFinalized);
        Assert.True(exporter.StoreDisposed);
        Assert.Equal(0, exporter.StagedRowCount);
#pragma warning restore IDISP016
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public async Task Exporter_Shutdown_AfterIoFailure_ReturnsFalse_ThenRetryFlushesStagedRows()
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
        var meterName = TestProvider.NewMeterName("shutdown-io-failure");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        meter.CreateCounter<long>("test.shutdown_io_failure").Add(1);

        Assert.True(provider.ForceFlush());
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");

        Assert.False(exporter.Shutdown(Timeout.Infinite));

        File.Delete(blocker);

        // The failed shutdown did not finalize the store, so Dispose retries the final flush and
        // publishes the preserved staged rows.
#pragma warning disable IDISP017 // Explicit Dispose is the retry action under test; the using scope later calls the idempotent Dispose again.
        exporter.Dispose();
#pragma warning restore IDISP017
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public async Task Exporter_Dispose_InfiniteFinalFlushFailure_SurfacesDiagnosticAndAppliesTerminalPolicy()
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
        var meterName = TestProvider.NewMeterName("dispose-failure");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        using var listener = new RecordingEventListener();
        meter.CreateCounter<long>("test.dispose_failure").Add(1);

        Assert.True(provider.ForceFlush());
        Assert.Equal(1, exporter.StagedRowCount);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");

#pragma warning disable IDISP016 // Terminal-policy state and diagnostics are inspected after explicit disposal.
#pragma warning disable IDISP017 // Explicit Dispose under an infinite deadline is the terminal-policy action under test.
        exporter.Dispose();
#pragma warning restore IDISP017

        Assert.False(exporter.StoreFaulted);
        Assert.True(exporter.StoreFinalized);
        Assert.True(exporter.StoreDisposed);
        Assert.Equal(1, exporter.StagedRowCount);

        var failure = exporter.LastFailure;
        Assert.NotNull(failure);
        Assert.Equal("Dispose", failure.Operation);
        Assert.Equal("final-flush-incomplete", failure.Context);
        Assert.IsType<IOException>(failure.Exception);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.False(exporter.ForceFlush());
#pragma warning restore IDISP016

        var storeEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "FlushFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "TryFlushAndDispose", StringComparison.Ordinal));
        Assert.NotNull(storeEvent);
        Assert.Equal("final-flush-failed", PayloadString(storeEvent, "context"));
        Assert.Equal("System.IO.IOException", PayloadString(storeEvent, "exceptionType"));
        Assert.Equal(1L, PayloadLong(storeEvent, "stagedRows"));
        Assert.False(PayloadBool(storeEvent, "storeFaulted"));

        var operationEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "OperationFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "Dispose", StringComparison.Ordinal));
        Assert.NotNull(operationEvent);
        Assert.Equal("final-flush-incomplete", PayloadString(operationEvent, "context"));
        Assert.Equal("System.IO.IOException", PayloadString(operationEvent, "exceptionType"));
        Assert.Equal(1L, PayloadLong(operationEvent, "stagedRows"));

        var disposeEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "DisposeFailed", StringComparison.Ordinal));
        Assert.NotNull(disposeEvent);
        Assert.Equal("System.IO.IOException", PayloadString(disposeEvent, "exceptionType"));
        Assert.Equal(1L, PayloadLong(disposeEvent, "stagedRows"));
        Assert.True(PayloadLong(disposeEvent, "stagedBytes") > 0);
        Assert.False(PayloadBool(disposeEvent, "storeFaulted"));
        Assert.True(PayloadBool(disposeEvent, "storeReleased"));
        Assert.Equal(string.Empty, PayloadString(disposeEvent, "releaseExceptionType"));
    }

    [Fact]
    public void Store_CloseForTerminalDispose_ClosesAcceptanceAndSnapshotsCountsAtomically()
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
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(2, now), now));
        var rows = store.StagedRowCount;
        var bytes = store.StagedBytes;

        store.CloseForTerminalDispose(out var snapshotRows, out var snapshotBytes, out var storeFaulted);

        Assert.Equal(rows, snapshotRows);
        Assert.Equal(bytes, snapshotBytes);
        Assert.False(storeFaulted);
        Assert.False(store.IsDisposed);
        Assert.Equal(rows, store.StagedRowCount);
        Assert.Equal(bytes, store.StagedBytes);
        Assert.Throws<ObjectDisposedException>(() => store.StageAndMaybeFlush(CreateBatch(1, now), now));
        Assert.Equal(rows, store.StagedRowCount);
        Assert.Equal(bytes, store.StagedBytes);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        // The failed-dispose terminal policy calls the close helper once per policy application;
        // a repeated call remains consistent and does not alter the snapshot.
        store.CloseForTerminalDispose(out var secondRows, out var secondBytes, out var secondFaulted);
        Assert.Equal(rows, secondRows);
        Assert.Equal(bytes, secondBytes);
        Assert.False(secondFaulted);

#pragma warning disable IDISP016 // Closed and disposed store state is inspected after explicit disposal.
#pragma warning disable IDISP017 // Explicit Dispose is the terminal-policy release step under test.
        store.Dispose();
#pragma warning restore IDISP017
#pragma warning restore IDISP016
        Assert.True(store.IsDisposed);
        Assert.Throws<ObjectDisposedException>(() => store.StageAndMaybeFlush(CreateBatch(1, now), now));
        Assert.Equal(rows, store.StagedRowCount);
        Assert.Equal(bytes, store.StagedBytes);
    }

    [Fact]
    public async Task Store_TryFlushAndDispose_FailureCapturesExceptionAndContext()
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
        using var listener = new RecordingEventListener();
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(3, now), now));

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(now.UtcDateTime);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");

        Assert.False(store.TryFlushAndDispose(Timeout.Infinite, out var completed));
        Assert.False(completed);
        Assert.False(store.IsFaulted);
        Assert.Equal(3, store.StagedRowCount);

        var failure = store.LastFailure;
        Assert.NotNull(failure);
        Assert.Equal("TryFlushAndDispose", failure.Operation);
        Assert.Equal("final-flush-failed", failure.Context);
        Assert.IsType<IOException>(failure.Exception);

        var storeEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "FlushFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "TryFlushAndDispose", StringComparison.Ordinal));
        Assert.NotNull(storeEvent);
        Assert.Equal("final-flush-failed", PayloadString(storeEvent, "context"));
        Assert.Equal("System.IO.IOException", PayloadString(storeEvent, "exceptionType"));
        Assert.Equal(3L, PayloadLong(storeEvent, "stagedRows"));
        Assert.False(PayloadBool(storeEvent, "storeFaulted"));

        File.Delete(blocker);
        Assert.True(store.TryFlushAndDispose(Timeout.Infinite, out completed));
        Assert.True(completed);
        Assert.Equal(0, store.StagedRowCount);

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(3L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public async Task Store_TruncateFailure_RollsBackTransaction_KeepsConnectionUsableAndRetryPublishes()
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

        var stagedAt = DateTimeOffset.UtcNow;
        var firstTimestamp = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        var secondTimestamp = firstTimestamp.AddDays(1);
        using var store = new DuckDbMetricStore(options);
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(1, firstTimestamp), stagedAt));
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(1, secondTimestamp), stagedAt));
        var stagedBytes = store.StagedBytes;
        Assert.Equal(2, store.StagedRowCount);

        CloseStoreAppenders(store);
        var connection = GetStoreConnection(store);
        AddForeignKeyBlocker(connection, firstTimestamp);

        // TRUNCATE fails because the staged row is still referenced by the blocker table. The failed
        // transaction must roll back so the connection stays usable and rollback deletes the published
        // finals; the original exception propagates and staging remains intact for a later retry.
        var thrown = Assert.Throws<DuckDBException>(() => store.Flush());
        Assert.Contains("foreign key", thrown.Message, StringComparison.OrdinalIgnoreCase);
        Assert.False(store.IsFaulted);
        Assert.Equal(2, store.StagedRowCount);
        Assert.Equal(stagedBytes, store.StagedBytes);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Equal(2L, TestDb.ScalarLong(connection, "SELECT COUNT(*) FROM stage_metric_points"));
        var leftovers = Directory.EnumerateFiles(
            Path.Combine(temp.Path, TestDb.PointsDirectory),
            "*.tmp",
            SearchOption.AllDirectories).ToArray();
        Assert.Empty(leftovers);

        TestDb.Execute(connection, "DROP TABLE test_fk_blocker;");
        store.Flush();
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(2, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(2L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public async Task Store_SalvageCleanupFailure_PreservesPrimaryError_FaultsStore_AndPreventsRepublish()
    {
        if (!OperatingSystem.IsWindows())
        {
            // A read-only file blocks File.Delete on Windows; other platforms permit deleting it.
            return;
        }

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

        var stagedAt = DateTimeOffset.UtcNow;
        var firstTimestamp = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        var secondTimestamp = firstTimestamp.AddDays(1);
        using var store = new DuckDbMetricStore(options);
        using var listener = new RecordingEventListener();
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(1, firstTimestamp), stagedAt));
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(CreateBatch(1, secondTimestamp), stagedAt));
        var stagedBytes = store.StagedBytes;
        Assert.Equal(2, store.StagedRowCount);

        string? finalPath = null;
        try
        {
            CloseStoreAppenders(store);
            var connection = GetStoreConnection(store);
            AddForeignKeyBlocker(connection, firstTimestamp);

            var partition = new PartitionKey(
                MetricTable.MetricPoints,
                DateOnly.FromDateTime(firstTimestamp.UtcDateTime),
                Hour: null);
            var writePartition = typeof(DuckDbMetricStore).GetMethod("WritePartitionFileLocked", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(writePartition);
            var stagedFile = writePartition.Invoke(store, [partition, CancellationToken.None]);
            Assert.NotNull(stagedFile);

            var stagedFileType = stagedFile.GetType();
            var tempPath = (string)stagedFileType.GetProperty("TempPath")!.GetValue(stagedFile)!;
            finalPath = (string)stagedFileType.GetProperty("FinalPath")!.GetValue(stagedFile)!;
            Assert.True(File.Exists(tempPath));
            File.SetAttributes(tempPath, FileAttributes.ReadOnly);

            var pendingList = (System.Collections.IList)Activator.CreateInstance(typeof(List<>).MakeGenericType(stagedFileType))!;
            Assert.Equal(0, pendingList.Add(stagedFile));

            var publish = typeof(DuckDbMetricStore).GetMethod("PublishAndResetLocked", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(publish);

            // The publish move succeeds, TRUNCATE fails on the FK blocker, rollback delete fails on the
            // read-only final (retaining P1), and the salvage DELETE also fails on the FK blocker.
            var thrown = Assert.Throws<TargetInvocationException>(() => publish.Invoke(store, [pendingList]));
            var primary = thrown.InnerException;
            Assert.IsType<DuckDBException>(primary);
            Assert.Contains("foreign key", primary!.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("TruncateStagingLocked", primary.StackTrace, StringComparison.Ordinal);
            Assert.True(store.IsFaulted);
            Assert.Same(primary, store.FaultError);
            Assert.Same(primary, store.LastError);
            Assert.Equal("PublishAndResetLocked", store.LastFailure!.Operation);
            Assert.Equal("salvage-cleanup-failed", store.LastFailure.Context);
            Assert.NotNull(store.CleanupError);
            Assert.NotSame(primary, store.CleanupError);
            Assert.Contains("foreign key", store.CleanupError!.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("DiscardPublishedPartitionsLocked", store.CleanupError.StackTrace, StringComparison.Ordinal);

            // Retained final remains visible once; its rows and the unpublished partition's rows remain
            // accounted in staging (cleanup DELETE failed).
            Assert.True(File.Exists(finalPath));
            Assert.Equal(2, store.StagedRowCount);
            Assert.Equal(stagedBytes, store.StagedBytes);
            Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

            await using (var reader = TestDb.OpenInMemory())
            {
                Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
            }

            var cleanupEvent = listener.Events.LastOrDefault(
                e => string.Equals(e.Name, "CleanupFailed", StringComparison.Ordinal));
            Assert.NotNull(cleanupEvent);
            Assert.Equal("PublishAndResetLocked", PayloadString(cleanupEvent, "operation"));
            Assert.Equal("DuckDB.NET.Data.DuckDBException", PayloadString(cleanupEvent, "primaryExceptionType"));
            Assert.Equal("DuckDB.NET.Data.DuckDBException", PayloadString(cleanupEvent, "cleanupExceptionType"));
            Assert.Equal(1L, PayloadLong(cleanupEvent, "retainedPartitions"));
            Assert.Equal(2L, PayloadLong(cleanupEvent, "stagedRows"));
            Assert.Equal(stagedBytes, PayloadLong(cleanupEvent, "stagedBytes"));

            // Every subsequent operation fails with the recorded primary fault without republishing or
            // accepting new rows; accepted staged rows stay accounted for.
            var flushError = Assert.Throws<DuckDBException>(() => store.Flush());
            Assert.Same(primary, flushError);
            var tryFlushError = Assert.Throws<DuckDBException>(() => store.TryFlush(5_000));
            Assert.Same(primary, tryFlushError);
            var stageError = Assert.Throws<DuckDBException>(() => store.StageAndMaybeFlush(CreateBatch(1, secondTimestamp.AddDays(1)), stagedAt));
            Assert.Same(primary, stageError);
            var disposeError = Assert.Throws<DuckDBException>(() =>
            {
                _ = store.TryFlushAndDispose(Timeout.Infinite, out _);
            });
            Assert.Same(primary, disposeError);
            Assert.False(store.IsDisposed);

            Assert.Equal(2, store.StagedRowCount);
            Assert.Equal(stagedBytes, store.StagedBytes);
            Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
            await using (var reader = TestDb.OpenInMemory())
            {
                Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
            }
        }
        finally
        {
            if (finalPath is not null && File.Exists(finalPath))
            {
                File.SetAttributes(finalPath, FileAttributes.Normal);
            }
        }
    }

    [Fact]
    public async Task Store_BatchCloseFailure_RollsBackTransaction_AndRetryPublishesOnce()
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

        var stagedAt = DateTimeOffset.UtcNow;
        var day1 = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        var day2 = day1.AddDays(1);
        using var store = new DuckDbMetricStore(options);
        var connection = GetStoreConnection(store);

        var baseline = new MetricBatch();
        baseline.Add(CreatePoint(day1, "lifecycle.baseline_point", 1.0));
        baseline.Add(CreateHistogram(day1, "lifecycle.baseline_hist", 2.0));
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(baseline, stagedAt));
        var baselineRows = store.StagedRowCount;
        var baselineBytes = store.StagedBytes;
        Assert.Equal(2, baselineRows);
        Assert.True(baselineBytes > 0);
        Assert.Equal(1L, TestDb.ScalarLong(connection, "SELECT COUNT(*) FROM stage_metric_points"));
        Assert.Equal(1L, TestDb.ScalarLong(connection, "SELECT COUNT(*) FROM stage_histograms"));

        // A real close failure on Histograms (duplicate unique metric name) occurs after the
        // multi-table batch's Points/Exemplars rows were appended and would otherwise be flushed.
        TestDb.Execute(connection, "CREATE UNIQUE INDEX test_rollback_points_name ON stage_metric_points(metric_name);");
        TestDb.Execute(connection, "CREATE UNIQUE INDEX test_rollback_hist_name ON stage_histograms(metric_name);");

        var failed = new MetricBatch();
        failed.Add(CreatePoint(day2, "lifecycle.retry_point_a", 3.0));
        failed.Add(CreatePoint(day2, "lifecycle.retry_point_b", 4.0));
        failed.Add(CreateHistogram(day2, "lifecycle.baseline_hist", 5.0));
        failed.Add(CreateExemplar(day2, "lifecycle.retry_exemplar", 6.0));

        var thrown = Assert.Throws<DuckDBException>(() => store.StageAndMaybeFlush(failed, stagedAt));
        Assert.Contains("Duplicate key", thrown.Message, StringComparison.OrdinalIgnoreCase);
        Assert.False(store.IsFaulted);
        Assert.Null(store.FaultError);
        Assert.Equal(baselineRows, store.StagedRowCount);
        Assert.Equal(baselineBytes, store.StagedBytes);
        Assert.Equal(1L, TestDb.ScalarLong(connection, "SELECT COUNT(*) FROM stage_metric_points"));
        Assert.Equal(1L, TestDb.ScalarLong(connection, "SELECT COUNT(*) FROM stage_histograms"));
        Assert.Equal(0L, TestDb.ScalarLong(connection, "SELECT COUNT(*) FROM stage_exemplars"));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.HistogramsDirectory));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.ExemplarsDirectory));
        Assert.Empty(Directory.EnumerateFiles(temp.Path, "*.tmp", SearchOption.AllDirectories));

        // Flushing after the failed batch publishes only the baseline partition, proving the failed
        // batch left no dirty partitions, counters, or stale firstStagedAt state behind.
        store.Flush();
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.HistogramsDirectory));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.ExemplarsDirectory));

        TestDb.Execute(connection, "DROP INDEX test_rollback_points_name;");
        TestDb.Execute(connection, "DROP INDEX test_rollback_hist_name;");

        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(failed, stagedAt));
        Assert.Equal(4, store.StagedRowCount);
        Assert.True(store.StagedBytes > 0);
        store.Flush();
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(2, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Equal(2, TestDb.CountParquetFiles(temp.Path, TestDb.HistogramsDirectory));
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.ExemplarsDirectory));

        await using var reader = TestDb.OpenInMemory();
        var pointRow = TestDb.Query(
            reader,
            $"""
            SELECT COUNT(*), SUM(value_double)
            FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}
            """).Single();
        Assert.Equal(3L, pointRow[0]);
        Assert.Equal(8.0, pointRow[1]);
        Assert.Equal(2L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.HistogramsDirectory)}"));
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.ExemplarsDirectory)}"));
    }

    [Fact]
    public void Store_BatchAppenderCreationFailure_RollsBackTransaction_AndLeavesStagingUnchanged()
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

        var stagedAt = DateTimeOffset.UtcNow;
        var timestamp = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        using var store = new DuckDbMetricStore(options);
        var connection = GetStoreConnection(store);

        var baseline = new MetricBatch();
        baseline.Add(CreatePoint(timestamp, "lifecycle.baseline_point", 1.0));
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(baseline, stagedAt));
        var baselineRows = store.StagedRowCount;
        var baselineBytes = store.StagedBytes;

        // The Points appender is created first, then Histograms creation fails inside the batch
        // transaction. The partial appender must be discarded and the transaction rolled back.
        TestDb.Execute(connection, "DROP TABLE stage_histograms;");
        var failed = new MetricBatch();
        failed.Add(CreatePoint(timestamp.AddDays(1), "lifecycle.retry_point", 2.0));
        failed.Add(CreateHistogram(timestamp.AddDays(1), "lifecycle.retry_hist", 3.0));

        var thrown = Assert.Throws<DuckDBException>(() => store.StageAndMaybeFlush(failed, stagedAt));
        Assert.Contains("stage_histograms", thrown.Message, StringComparison.OrdinalIgnoreCase);
        Assert.False(store.IsFaulted);
        Assert.Null(store.FaultError);
        Assert.Equal(baselineRows, store.StagedRowCount);
        Assert.Equal(baselineBytes, store.StagedBytes);
        Assert.Equal(1L, TestDb.ScalarLong(connection, "SELECT COUNT(*) FROM stage_metric_points"));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Empty(Directory.EnumerateFiles(temp.Path, "*.tmp", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task Store_BatchRollbackFailure_FaultsStoreAndPreventsPublication()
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

        var stagedAt = DateTimeOffset.UtcNow;
        var timestamp = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        using var store = new DuckDbMetricStore(options);
        using var listener = new RecordingEventListener();
        var connectionField = typeof(DuckDbMetricStore).GetField("connection", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(connectionField);
        var originalConnection = Assert.IsType<DuckDBConnection>(connectionField.GetValue(store));
        using var failingConnection = new RollbackFailingConnection();
        connectionField.SetValue(store, failingConnection);
        originalConnection.Dispose();

        // Begin succeeds, appender creation fails because the replacement connection has no staging
        // schema, and the injected ROLLBACK failure must fault the store with both errors preserved.
        var batch = new MetricBatch();
        batch.Add(CreatePoint(timestamp, "lifecycle.rollback_failure", 1.0));
        var thrown = Assert.Throws<DuckDBException>(() => store.StageAndMaybeFlush(batch, stagedAt));
        Assert.True(store.IsFaulted);
        Assert.Same(thrown, store.FaultError);
        Assert.Equal("AppendBatchLocked", store.LastFailure!.Operation);
        Assert.Equal("rollback-failed", store.LastFailure.Context);
        var cleanupError = Assert.IsType<InvalidOperationException>(store.CleanupError);
        Assert.Contains("Injected rollback failure", cleanupError.Message, StringComparison.Ordinal);
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(0, store.StagedBytes);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var flushError = Assert.Throws<DuckDBException>(() => store.Flush());
        Assert.Same(thrown, flushError);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        var cleanupEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "CleanupFailed", StringComparison.Ordinal));
        Assert.NotNull(cleanupEvent);
        Assert.Equal("AppendBatchLocked", PayloadString(cleanupEvent, "operation"));
        Assert.Equal("System.InvalidOperationException", PayloadString(cleanupEvent, "cleanupExceptionType"));
        Assert.Contains("Injected rollback failure", PayloadString(cleanupEvent, "cleanupExceptionMessage"), StringComparison.Ordinal);
        Assert.Equal(0L, PayloadLong(cleanupEvent, "stagedRows"));
    }

    [Fact]
    public async Task Exporter_LifecycleLockTimeouts_DoNotBlockOnStoreGateSnapshot()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("lifecycle-gate-timeout");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        using var listener = new RecordingEventListener();
        meter.CreateCounter<long>("test.lifecycle_gate_timeout").Add(1);
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, exporter.StagedRowCount);
        var stagedBytes = exporter.StagedBytes;
        Assert.True(stagedBytes > 0);

        var lifecycleGate = GetPrivateField<Lock>(exporter, "lifecycleGate");
        var store = GetExporterStore(exporter);
        var storeGate = GetPrivateField<Lock>(store, "gate");

        using var acquired = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var holder = new Thread(() =>
        {
            lifecycleGate.Enter();
            try
            {
                storeGate.Enter();
                try
                {
                    acquired.Set();
                    release.Wait();
                }
                finally
                {
                    storeGate.Exit();
                }
            }
            finally
            {
                lifecycleGate.Exit();
            }
        })
        {
            IsBackground = true,
        };
        holder.Start();
        Assert.True(acquired.Wait(TimeSpan.FromSeconds(5)), "Gate holder did not acquire both gates.");

        try
        {
            var forceFlushWatch = Stopwatch.StartNew();
            var forceFlushResult = await Task.Run(() => exporter.ForceFlush(50)).WaitAsync(TimeSpan.FromSeconds(2));
            forceFlushWatch.Stop();
            Assert.False(forceFlushResult);
            Assert.True(forceFlushWatch.ElapsedMilliseconds < 1_500, $"ForceFlush took {forceFlushWatch.ElapsedMilliseconds} ms.");

            var shutdownWatch = Stopwatch.StartNew();
            var shutdownResult = await Task.Run(() => exporter.Shutdown(50)).WaitAsync(TimeSpan.FromSeconds(2));
            shutdownWatch.Stop();
            Assert.False(shutdownResult);
            Assert.True(shutdownWatch.ElapsedMilliseconds < 1_500, $"Shutdown took {shutdownWatch.ElapsedMilliseconds} ms.");
        }
        finally
        {
            release.Set();
            Assert.True(holder.Join(TimeSpan.FromSeconds(5)), "Gate holder did not release both gates.");
        }

        var forceFlushEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "OperationFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "ForceFlush", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "context"), "lifecycle-lock-timeout", StringComparison.Ordinal));
        Assert.NotNull(forceFlushEvent);
        Assert.Equal("lifecycle-lock-timeout", PayloadString(forceFlushEvent, "context"));
        Assert.Equal(1L, PayloadLong(forceFlushEvent, "stagedRows"));
        Assert.Equal(stagedBytes, PayloadLong(forceFlushEvent, "stagedBytes"));

        var shutdownEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "OperationFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "Shutdown", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "context"), "lifecycle-lock-timeout", StringComparison.Ordinal));
        Assert.NotNull(shutdownEvent);
        Assert.Equal("lifecycle-lock-timeout", PayloadString(shutdownEvent, "context"));
        Assert.Equal(1L, PayloadLong(shutdownEvent, "stagedRows"));
        Assert.Equal(stagedBytes, PayloadLong(shutdownEvent, "stagedBytes"));
    }

    [Fact]
    public async Task Exporter_LateFailedDisposePolicy_AfterConcurrentSuccessfulFinalization_DoesNotClobberFinalizedState()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("late-dispose-after-finalize");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        using var listener = new RecordingEventListener();
        meter.CreateCounter<long>("test.late_dispose_finalize").Add(1);
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, exporter.StagedRowCount);

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");

        // Simulate thread A's failing Dispose final-flush attempt before its terminal policy runs.
        Assert.False(InvokeShutdownCore(exporter, Timeout.Infinite, "Dispose"));
        Assert.False(exporter.StoreFinalized);
        Assert.Equal(1, exporter.StagedRowCount);

        File.Delete(blocker);

        // Thread B's Dispose retries and finalizes successfully before A enters the terminal policy.
#pragma warning disable IDISP016 // Finalized state and ForceFlush are inspected after explicit disposal.
#pragma warning disable IDISP017 // Explicit Dispose is the concurrent successful finalization under test.
        exporter.Dispose();
#pragma warning restore IDISP017
        Assert.True(exporter.StoreFinalized);
        Assert.True(exporter.StoreDisposed);
        Assert.True(exporter.ForceFlush());

        InvokeFailedDisposeTerminalPolicy(exporter);

        Assert.True(exporter.StoreFinalized);
        Assert.True(exporter.StoreDisposed);
        Assert.True(exporter.ForceFlush());
#pragma warning restore IDISP016
        Assert.False(GetPrivateField<bool>(GetExporterStore(exporter), "acceptanceClosed"));
        Assert.DoesNotContain(
            listener.Events,
            e => string.Equals(e.Name, "DisposeFailed", StringComparison.Ordinal));
        Assert.Equal(0, exporter.StagedRowCount);

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public async Task Exporter_LateFailedDisposePolicy_AfterConcurrentForceFlushRecovery_PreservesSuccessWithoutDisposeFailed()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("late-dispose-after-force-flush");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        using var listener = new RecordingEventListener();
        meter.CreateCounter<long>("test.late_dispose_force_flush").Add(1);
        Assert.True(provider.ForceFlush());
        Assert.Equal(1, exporter.StagedRowCount);

        var pointsRoot = Path.Combine(temp.Path, TestDb.PointsDirectory);
        Directory.CreateDirectory(pointsRoot);
        var date = DateOnly.FromDateTime(DateTime.UtcNow);
        var blocker = Path.Combine(pointsRoot, $"date={date:yyyy-MM-dd}");
        File.WriteAllText(blocker, "blocker");

        // Thread A's Dispose final flush fails transiently and leaves the store open.
        Assert.False(InvokeShutdownCore(exporter, Timeout.Infinite, "Dispose"));
        Assert.False(exporter.StoreFinalized);
        Assert.Equal(1, exporter.StagedRowCount);

        File.Delete(blocker);

        // A concurrent ForceFlush publishes all remaining staged rows before A's terminal policy runs.
        Assert.True(exporter.ForceFlush());
        Assert.False(exporter.StoreFinalized);
        Assert.Equal(0, exporter.StagedRowCount);
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));

        InvokeFailedDisposeTerminalPolicy(exporter);

        Assert.True(exporter.StoreFinalized);
        Assert.True(exporter.StoreDisposed);
        Assert.True(exporter.ForceFlush());
        Assert.DoesNotContain(
            listener.Events,
            e => string.Equals(e.Name, "DisposeFailed", StringComparison.Ordinal));
        Assert.Equal(0, exporter.StagedRowCount);

        await using var reader = TestDb.OpenInMemory();
        Assert.Equal(1L, TestDb.ScalarLong(reader, $"SELECT COUNT(*) FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}"));
    }

    [Fact]
    public void Exporter_ExportMaterializationException_EmitsEventAndRecordsFailure()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("export-materialization-failure");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var listener = new RecordingEventListener();

        Metric[] malformed = [null!];
        using var batch = new Batch<Metric>(malformed, malformed.Length);
        Assert.Equal(ExportResult.Failure, exporter.Export(in batch));

        var failure = exporter.LastFailure;
        Assert.NotNull(failure);
        Assert.Equal("Export", failure.Operation);
        Assert.Equal("stage-or-flush-failed", failure.Context);
        Assert.IsType<NullReferenceException>(failure.Exception);
        Assert.Null(GetExporterStore(exporter).LastFailure);

        var operationEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "OperationFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "Export", StringComparison.Ordinal));
        Assert.NotNull(operationEvent);
        Assert.Equal("stage-or-flush-failed", PayloadString(operationEvent, "context"));
        Assert.Equal("System.NullReferenceException", PayloadString(operationEvent, "exceptionType"));
        Assert.Equal(0L, PayloadLong(operationEvent, "stagedRows"));
        Assert.Equal(0L, PayloadLong(operationEvent, "stagedBytes"));
        Assert.False(PayloadBool(operationEvent, "storeFinalized"));
    }

    [Fact]
    public void Exporter_FailedBatchAppend_RecordsStoreAndExporterFailure_AndEmitsOneEvent()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 1_000_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 2_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("export-append-failure");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        using var listener = new RecordingEventListener();
        var counter = meter.CreateCounter<long>("test.export_append_failure");
        counter.Add(1);
        Assert.True(provider.ForceFlush());

        var store = GetExporterStore(exporter);
        var baselineRows = exporter.StagedRowCount;
        var baselineBytes = exporter.StagedBytes;
        Assert.Equal(1, baselineRows);
        Assert.True(baselineBytes > 0);

        var connection = GetStoreConnection(store);
        TestDb.Execute(connection, "CREATE UNIQUE INDEX test_export_append_failure_name ON stage_metric_points(metric_name);");

        counter.Add(1);
        Assert.False(provider.ForceFlush());

        var storeFailure = store.LastFailure;
        Assert.NotNull(storeFailure);
        Assert.Equal("StageAndMaybeFlush", storeFailure.Operation);
        Assert.Equal("batch-append-failed", storeFailure.Context);
        Assert.IsType<DuckDBException>(storeFailure.Exception);

        var exporterFailure = exporter.LastFailure;
        Assert.NotNull(exporterFailure);
        Assert.Equal("Export", exporterFailure.Operation);
        Assert.Equal("stage-or-flush-failed", exporterFailure.Context);
        Assert.Same(storeFailure.Exception, exporterFailure.Exception);
        Assert.False(store.IsFaulted);
        Assert.Equal(baselineRows, exporter.StagedRowCount);
        Assert.Equal(baselineBytes, exporter.StagedBytes);

        var storeEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "FlushFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "StageAndMaybeFlush", StringComparison.Ordinal));
        Assert.NotNull(storeEvent);
        Assert.Equal("batch-append-failed", PayloadString(storeEvent, "context"));
        Assert.Equal("DuckDB.NET.Data.DuckDBException", PayloadString(storeEvent, "exceptionType"));
        Assert.Equal((long)baselineRows, PayloadLong(storeEvent, "stagedRows"));
        Assert.Equal(baselineBytes, PayloadLong(storeEvent, "stagedBytes"));
        Assert.False(PayloadBool(storeEvent, "storeFaulted"));
        Assert.Single(
            listener.Events,
            e => string.Equals(e.Name, "FlushFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "StageAndMaybeFlush", StringComparison.Ordinal));
        Assert.DoesNotContain(
            listener.Events,
            e => string.Equals(e.Name, "OperationFailed", StringComparison.Ordinal)
                && string.Equals(PayloadString(e, "operation"), "Export", StringComparison.Ordinal));

        TestDb.Execute(connection, "DROP INDEX test_export_append_failure_name;");
    }

    [Fact]
    public void Exporter_BackpressureRejection_RecordsReasonAndEmitsObservableEventWithCounts()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromHours(1),
            FlushRowThreshold = 10,
            FlushByteThreshold = 0,
            MaxStagedRows = 10,
            MaxStagedBytes = 1_000_000,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var meterName = TestProvider.NewMeterName("export-backpressure");
        using var provider = TestProvider.Build(meterName, TestProvider.LongIntervalReader(exporter));
        using var meter = new Meter(meterName);
        using var listener = new RecordingEventListener();
        var counter = meter.CreateCounter<long>("test.export_backpressure");
        for (var i = 0; i < 11; i++)
        {
            counter.Add(1, new KeyValuePair<string, object?>("bucket", i));
        }

        Assert.False(provider.ForceFlush());
        Assert.Equal(0, exporter.StagedRowCount);

        var failure = exporter.LastFailure;
        Assert.NotNull(failure);
        Assert.Equal("Export", failure.Operation);
        Assert.Equal("backpressure", failure.Context);
        var exception = Assert.IsType<InvalidOperationException>(failure.Exception);
        Assert.Contains("MaxStagedRows", exception.Message, StringComparison.Ordinal);
        Assert.Contains("11", exception.Message, StringComparison.Ordinal);
        Assert.Contains("10", exception.Message, StringComparison.Ordinal);

        var backpressureEvent = listener.Events.LastOrDefault(
            e => string.Equals(e.Name, "ExportBackpressure", StringComparison.Ordinal));
        Assert.NotNull(backpressureEvent);
        Assert.Equal("Export", PayloadString(backpressureEvent, "operation"));
        Assert.Equal("backpressure", PayloadString(backpressureEvent, "context"));
        var reason = PayloadString(backpressureEvent, "reason");
        Assert.Contains("MaxStagedRows", reason, StringComparison.Ordinal);
        Assert.Contains("11", reason, StringComparison.Ordinal);
        Assert.Equal(11L, PayloadLong(backpressureEvent, "batchRows"));
        Assert.True(PayloadLong(backpressureEvent, "batchBytes") > 0);
        Assert.Equal(0L, PayloadLong(backpressureEvent, "stagedRows"));
        Assert.Equal(0L, PayloadLong(backpressureEvent, "stagedBytes"));
    }

    [Fact]
    public async Task Store_BatchPerPartitionDeltaMerge_PreservesTalliesAndFirstStagedAt()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            FlushAge = TimeSpan.FromSeconds(30),
            FlushRowThreshold = 1_000_000,
            FlushByteThreshold = 0,
            MaxStagedRows = 1_000_000,
            MaxStagedBytes = 10_000_000,
            PartitionByHour = true,
            EnableBackgroundMaintenance = false,
        };

        var stagedAt = new DateTimeOffset(2026, 12, 18, 0, 0, 0, TimeSpan.Zero);
        var hour12 = new DateTimeOffset(2026, 12, 17, 12, 0, 0, TimeSpan.Zero);
        var stagedAt2 = stagedAt.AddSeconds(10);
        using var store = new DuckDbMetricStore(options);

        var pointA = CreatePoint(hour12.AddMinutes(5), "delta.point.a", 1.0);
        var pointB = CreatePoint(hour12.AddMinutes(55), "delta.point.b", 2.0);
        var histogram = CreateHistogram(hour12.AddMinutes(20), "delta.histogram", 3.0);
        var exemplar = CreateExemplar(hour12.AddMinutes(10), "delta.exemplar", 4.0);
        var firstBatch = new MetricBatch();
        firstBatch.Add(pointA);
        firstBatch.Add(pointB);
        firstBatch.Add(histogram);
        firstBatch.Add(exemplar);

        var firstBatchBytes = ByteEstimate.For(pointA)
            + ByteEstimate.For(pointB)
            + ByteEstimate.For(histogram)
            + ByteEstimate.For(exemplar);
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(firstBatch, stagedAt));
        Assert.Equal(4, store.StagedRowCount);
        Assert.Equal(firstBatchBytes, store.StagedBytes);

        var pointC = CreatePoint(hour12.AddMinutes(30), "delta.point.c", 5.0);
        var pointD = CreatePoint(hour12.AddHours(1).AddMinutes(5), "delta.point.d", 6.0);
        var secondBatch = new MetricBatch();
        secondBatch.Add(pointC);
        secondBatch.Add(pointD);
        var totalBytes = firstBatchBytes + ByteEstimate.For(pointC) + ByteEstimate.For(pointD);
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(secondBatch, stagedAt2));
        Assert.Equal(6, store.StagedRowCount);
        Assert.Equal(totalBytes, store.StagedBytes);
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.HistogramsDirectory));
        Assert.Equal(0, TestDb.CountParquetFiles(temp.Path, TestDb.ExemplarsDirectory));

        // The first staged timestamp must still be stagedAt, so an empty batch 31 seconds later
        // triggers the 30-second age flush even though the second batch arrived at stagedAt + 10s.
        Assert.Equal(StageStatus.Success, store.StageAndMaybeFlush(new MetricBatch(), stagedAt.AddSeconds(31)));
        Assert.Equal(0, store.StagedRowCount);
        Assert.Equal(0L, store.StagedBytes);
        Assert.Equal(2, TestDb.CountParquetFiles(temp.Path, TestDb.PointsDirectory));
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.HistogramsDirectory));
        Assert.Equal(1, TestDb.CountParquetFiles(temp.Path, TestDb.ExemplarsDirectory));

        await using var reader = TestDb.OpenInMemory();
        var pointRow = TestDb.Query(
            reader,
            $"""
            SELECT COUNT(*), SUM(value_double)
            FROM {TestDb.ParquetScan(temp.Path, TestDb.PointsDirectory)}
            """).Single();
        Assert.Equal(4L, pointRow[0]);
        Assert.Equal(14.0, pointRow[1]);
        var histogramRow = TestDb.Query(
            reader,
            $"""
            SELECT COUNT(*), SUM(sum_double)
            FROM {TestDb.ParquetScan(temp.Path, TestDb.HistogramsDirectory)}
            """).Single();
        Assert.Equal(1L, histogramRow[0]);
        Assert.Equal(3.0, histogramRow[1]);
        var exemplarRow = TestDb.Query(
            reader,
            $"""
            SELECT COUNT(*), SUM(value_double)
            FROM {TestDb.ParquetScan(temp.Path, TestDb.ExemplarsDirectory)}
            """).Single();
        Assert.Equal(1L, exemplarRow[0]);
        Assert.Equal(4.0, exemplarRow[1]);
    }

    private static DuckDbMetricStore GetExporterStore(DuckDbMetricExporter exporter)
    {
        var field = typeof(DuckDbMetricExporter).GetField("store", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        var store = field.GetValue(exporter) as DuckDbMetricStore;
        Assert.NotNull(store);
        return store;
    }

    private static T GetPrivateField<T>(object target, string fieldName)
    {
        var field = target.GetType().GetField(fieldName, BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        return Assert.IsType<T>(field.GetValue(target));
    }

    private static bool InvokeShutdownCore(DuckDbMetricExporter exporter, int timeoutMilliseconds, string operation)
    {
        var method = typeof(DuckDbMetricExporter).GetMethod("ShutdownCore", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(method);
        return Assert.IsType<bool>(method.Invoke(exporter, [timeoutMilliseconds, operation]));
    }

    private static void InvokeFailedDisposeTerminalPolicy(DuckDbMetricExporter exporter)
    {
        var method = typeof(DuckDbMetricExporter).GetMethod("ApplyFailedDisposeTerminalPolicy", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(method);
        _ = method.Invoke(exporter, null);
    }

    private static DuckDBConnection GetStoreConnection(DuckDbMetricStore store)
    {
        var field = typeof(DuckDbMetricStore).GetField("connection", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        var connection = field.GetValue(store) as DuckDBConnection;
        Assert.NotNull(connection);
        return connection;
    }

    private static void CloseStoreAppenders(DuckDbMetricStore store)
    {
        var close = typeof(DuckDbMetricStore).GetMethod("CloseAppendersLocked", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(close);
        _ = close.Invoke(store, null);
    }

    private static void AddForeignKeyBlocker(DuckDBConnection connection, DateTimeOffset timestamp)
    {
        TestDb.Execute(connection, "ALTER TABLE stage_metric_points ADD PRIMARY KEY (ts_utc, metric_name);");
        TestDb.Execute(
            connection,
            "CREATE TABLE test_fk_blocker (ts_utc TIMESTAMPTZ, metric_name VARCHAR, " +
            "FOREIGN KEY (ts_utc, metric_name) REFERENCES stage_metric_points (ts_utc, metric_name));");
        TestDb.Execute(
            connection,
            $"INSERT INTO test_fk_blocker VALUES ({DuckDbSql.TimestampLiteral(timestamp)}, {DuckDbSql.Quote("lifecycle.metric")});");
    }

    private static string PayloadString(CapturedEvent capturedEvent, string name)
    {
        Assert.True(capturedEvent.Payload.TryGetValue(name, out var value), $"Event '{capturedEvent.Name}' has no payload '{name}'.");
        return Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;
    }

    private static long PayloadLong(CapturedEvent capturedEvent, string name)
    {
        Assert.True(capturedEvent.Payload.TryGetValue(name, out var value), $"Event '{capturedEvent.Name}' has no payload '{name}'.");
        return Convert.ToInt64(value, CultureInfo.InvariantCulture);
    }

    private static bool PayloadBool(CapturedEvent capturedEvent, string name)
    {
        Assert.True(capturedEvent.Payload.TryGetValue(name, out var value), $"Event '{capturedEvent.Name}' has no payload '{name}'.");
        return Convert.ToBoolean(value, CultureInfo.InvariantCulture);
    }

    private static MetricBatch CreateBatch(int rows, DateTimeOffset timestamp)
    {
        var batch = new MetricBatch();
        for (var i = 0; i < rows; i++)
        {
            batch.Add(CreatePoint(timestamp, "lifecycle.metric", 1.0));
        }

        return batch;
    }

    private static MetricPointRecord CreatePoint(DateTimeOffset timestamp, string metricName, double value)
    {
        return new MetricPointRecord(
            timestamp,
            metricName,
            MetricUnit: null,
            "LongSum",
            "Cumulative",
            value,
            Array.Empty<string>(),
            Array.Empty<string>(),
            Array.Empty<string>(),
            Array.Empty<string>(),
            IsOverflow: false);
    }

    private static HistogramRecord CreateHistogram(DateTimeOffset timestamp, string metricName, double sum)
    {
        return new HistogramRecord(
            timestamp,
            metricName,
            MetricUnit: null,
            Temporality: "Cumulative",
            Count: 1,
            Sum: sum,
            Min: null,
            Max: null,
            ExplicitBounds: null,
            BucketCounts: null,
            ExpScale: null,
            ExpZeroCount: null,
            PosOffset: null,
            PosCounts: null,
            NegOffset: null,
            NegCounts: null,
            AttributeKeys: Array.Empty<string>(),
            AttributeValues: Array.Empty<string>(),
            ResourceKeys: Array.Empty<string>(),
            ResourceValues: Array.Empty<string>(),
            IsOverflow: false);
    }

    private static ExemplarRecord CreateExemplar(DateTimeOffset timestamp, string metricName, double value)
    {
        return new ExemplarRecord(
            timestamp,
            metricName,
            value,
            TraceId: null,
            SpanId: null,
            FilteredKeys: Array.Empty<string>(),
            FilteredValues: Array.Empty<string>());
    }

    private sealed class RollbackFailingConnection : DuckDBConnection
    {
        public RollbackFailingConnection()
            : base("Data Source=:memory:")
        {
            this.Open();
        }

        public override DuckDBCommand CreateCommand()
        {
            return new RollbackFailingCommand(this);
        }
    }

    private sealed class RollbackFailingCommand : DuckDBCommand
    {
        public RollbackFailingCommand(DuckDBConnection connection)
            : base(string.Empty, connection)
        {
        }

        public override int ExecuteNonQuery()
        {
            if (this.CommandText.Contains("ROLLBACK", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException("Injected rollback failure.");
            }

            return base.ExecuteNonQuery();
        }
    }

#pragma warning disable IDISP003, IDISP006 // The probe exposes commands whose disposal is owned by DuckDbSql.
    private sealed class CancellationProbeConnection : DuckDBConnection
    {
        public CancellationProbeConnection()
            : base("Data Source=:memory:")
        {
            this.Open();
        }

        public Action? OnCreateCommand { get; set; }

        public CancellationProbeCommand? NextCommand { get; set; }

        public CancellationProbeCommand? LastCommand { get; private set; }

        public override DuckDBCommand CreateCommand()
        {
            var command = this.NextCommand ?? new CancellationProbeCommand(this);
            this.NextCommand = null;
            this.LastCommand = command;
            this.OnCreateCommand?.Invoke();
            return command;
        }
    }
#pragma warning restore IDISP003, IDISP006

    private sealed class CancellationProbeCommand : DuckDBCommand
    {
        public CancellationProbeCommand(DuckDBConnection connection)
            : base(string.Empty, connection)
        {
        }

        public Action? OnExecuteNonQuery { get; set; }

        public Action? OnExecuteScalar { get; set; }

        public int ExecuteNonQueryCalls { get; private set; }

        public int ExecuteScalarCalls { get; private set; }

        public int CancelCalls { get; private set; }

        public override void Cancel()
        {
            this.CancelCalls++;
            base.Cancel();
        }

        public override int ExecuteNonQuery()
        {
            this.ExecuteNonQueryCalls++;
            if (this.OnExecuteNonQuery is not null)
            {
                this.OnExecuteNonQuery();
                return 0;
            }

            return base.ExecuteNonQuery();
        }

        public override object? ExecuteScalar()
        {
            this.ExecuteScalarCalls++;
            if (this.OnExecuteScalar is not null)
            {
                this.OnExecuteScalar();
                return 42L;
            }

            return base.ExecuteScalar();
        }
    }
}
