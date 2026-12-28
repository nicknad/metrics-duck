using System.Diagnostics;

namespace MetricsDuck.Internal;

internal enum MetricsDuckProfileStage
{
    ExportTotal,
    Materialize,
    StageAndMaybeFlushCall,
    StoreGateWait,
    StoreGateHeld,
    AppendTotal,
    AppendOpenAppenders,
    AppendRows,
    AppendArrowBuildPoints,
    AppendArrowNativePoints,
    AppendArrowBuildHistograms,
    AppendArrowNativeHistograms,
    AppendArrowBuildExemplars,
    AppendArrowNativeExemplars,
    AppendCloseAppenders,
    AppendCommit,
    FlushTotal,
    FlushFileGateWait,
    FlushCopyPartition,
    FlushPublishTruncate,
}

internal interface IMetricsDuckProfileSink
{
    void Record(MetricsDuckProfileStage stage, long elapsedTimestampTicks);
}

internal static class MetricsDuckProfiler
{
    private static IMetricsDuckProfileSink? sink;

    public static bool IsEnabled => Volatile.Read(ref sink) is not null;

    public static IDisposable Attach(IMetricsDuckProfileSink profileSink)
    {
        ArgumentNullException.ThrowIfNull(profileSink);
        if (Interlocked.CompareExchange(ref sink, profileSink, null) is not null)
        {
            throw new InvalidOperationException("A MetricsDuck profiler sink is already attached.");
        }

        return new Scope(profileSink);
    }

    public static long Timestamp()
    {
        return Volatile.Read(ref sink) is null ? 0 : Stopwatch.GetTimestamp();
    }

    public static void RecordSince(MetricsDuckProfileStage stage, long startTimestamp)
    {
        if (startTimestamp == 0)
        {
            return;
        }

        var current = Volatile.Read(ref sink);
        if (current is null)
        {
            return;
        }

        var elapsed = Stopwatch.GetTimestamp() - startTimestamp;
        if (elapsed >= 0)
        {
            current.Record(stage, elapsed);
        }
    }

    private sealed class Scope(IMetricsDuckProfileSink owner) : IDisposable
    {
        private int disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref this.disposed, 1) == 0)
            {
                _ = Interlocked.CompareExchange(ref sink, null, owner);
            }
        }
    }
}
