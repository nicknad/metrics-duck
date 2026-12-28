using System.Reflection;
using MetricsDuck;
using MetricsDuck.Internal;

namespace MetricsDuck.Tests;

public sealed class MaintenanceCoordinationTests
{
    [Fact]
    public async Task Dispose_WaitsForManualMaintenance_AndKeepsWriterLockUntilItStops()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            EnableBackgroundMaintenance = false,
        };

        using var exporter = new DuckDbMetricExporter(options);
        var store = GetField<DuckDbMetricStore>(exporter, "store");
        var maintenance = GetField<ParquetMaintenanceService>(exporter, "maintenance");

        Task<DuckDbMetricMaintenanceResult> passTask;
        Task disposeTask;
        Monitor.Enter(store.FileGate);
        try
        {
            passTask = Task.Run(() => exporter.RunMaintenanceOnce());
            Assert.True(SpinWait.SpinUntil(() => GetField<int>(maintenance, "activePasses") > 0, TimeSpan.FromSeconds(2)));

#pragma warning disable IDISP017 // Explicit disposal is run concurrently to verify it waits for the active pass.
            disposeTask = Task.Run(() => exporter.Dispose());
#pragma warning restore IDISP017
            Assert.True(SpinWait.SpinUntil(() => GetField<bool>(exporter, "disposed"), TimeSpan.FromSeconds(2)));
            Assert.False(disposeTask.IsCompleted);

#pragma warning disable IDISP004 // Construction is expected to fail while the first exporter still owns the writer lock.
            var failure = Assert.Throws<IOException>(() =>
            {
                _ = new DuckDbMetricExporter(new DuckDbMetricExporterOptions
                {
                    DataDirectory = temp.Path,
                    EnableBackgroundMaintenance = false,
                });
            });
#pragma warning restore IDISP004
            Assert.Contains("already has an active MetricsDuck writer", failure.Message, StringComparison.Ordinal);
        }
        finally
        {
            Monitor.Exit(store.FileGate);
        }

        var result = await passTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.Canceled);
        await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));

        using var replacement = new DuckDbMetricExporter(options);
    }

    [Fact]
    public async Task RunOnce_CancellationWhileWaitingForPassOrFileGate_ReturnsPromptlyCanceled()
    {
        using var temp = new TempDirectory();
        var options = new DuckDbMetricExporterOptions
        {
            DataDirectory = temp.Path,
            EnableBackgroundMaintenance = false,
        };
        var gate = new object();
        using var service = new ParquetMaintenanceService(options, gate);

        // Monitor is thread-affine, so hold the gate on a dedicated thread and release it
        // through an event rather than exiting it on a continuation thread after an await.
        using var gateEntered = new ManualResetEventSlim();
        using var releaseGate = new ManualResetEventSlim();
        var gateHolder = new Thread(() =>
        {
            Monitor.Enter(gate);
            try
            {
                gateEntered.Set();
                releaseGate.Wait();
            }
            finally
            {
                Monitor.Exit(gate);
            }
        })
        {
            IsBackground = true,
        };

        gateHolder.Start();
        Assert.True(gateEntered.Wait(TimeSpan.FromSeconds(2)));
        try
        {
            using (var fileGateCancellation = new CancellationTokenSource())
            {
                var waitingForFileGate = Task.Run(() => service.RunOnce(DateTimeOffset.UtcNow, fileGateCancellation.Token));
                Assert.True(SpinWait.SpinUntil(() => GetField<int>(service, "activePasses") == 1, TimeSpan.FromSeconds(2)));
                fileGateCancellation.Cancel();

                var canceledResult = await waitingForFileGate.WaitAsync(TimeSpan.FromSeconds(2));
                Assert.True(canceledResult.Canceled);
                Assert.Equal(0, canceledResult.CompactedGroups);
            }

            var firstPass = Task.Run(() => service.RunOnce(DateTimeOffset.UtcNow));
            Assert.True(SpinWait.SpinUntil(() => GetField<int>(service, "activePasses") == 1, TimeSpan.FromSeconds(2)));
            using (var queuedCancellation = new CancellationTokenSource())
            {
                var queuedPass = Task.Run(() => service.RunOnce(DateTimeOffset.UtcNow, queuedCancellation.Token));
                Assert.True(SpinWait.SpinUntil(() => GetField<int>(service, "activePasses") == 2, TimeSpan.FromSeconds(2)));
                queuedCancellation.Cancel();

                var canceledResult = await queuedPass.WaitAsync(TimeSpan.FromSeconds(2));
                Assert.True(canceledResult.Canceled);
                Assert.Equal(0, canceledResult.CompactedGroups);
                Assert.False(firstPass.IsCompleted);
            }

            releaseGate.Set();
            var firstResult = await firstPass.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(firstResult.Canceled);
        }
        finally
        {
            releaseGate.Set();
            Assert.True(gateHolder.Join(TimeSpan.FromSeconds(5)));
        }

        service.RequestStop();
        Assert.True(service.WaitForStop(2_000));
        Assert.Throws<ObjectDisposedException>(() => service.RunManualOnce(DateTimeOffset.UtcNow, CancellationToken.None));
    }

    private static T GetField<T>(object instance, string name)
    {
        var field = instance.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        return (T)field.GetValue(instance)!;
    }
}
