namespace MetricsDuck.Internal;

internal interface IMetricStagingStore : IDisposable
{
    object FileGate { get; }

    FailureInfo? LastFailure { get; }

    bool IsFaulted { get; }

    bool IsDisposed { get; }

    int StagedRowCount { get; }

    long StagedBytes { get; }

    int StagedRowCountSnapshot { get; }

    long StagedBytesSnapshot { get; }

    long FirstStagedAtTicksSnapshot { get; }

    StageStatus StageAndMaybeFlush(MetricBatch batch, DateTimeOffset now);

    bool TryFlush(int timeoutMilliseconds);

    bool TryFlushAndDispose(int timeoutMilliseconds, out bool completed);

    void CloseForTerminalDispose(out long stagedRows, out long stagedBytes, out bool storeFaulted);
}
