using System.Diagnostics;
using System.Diagnostics.Tracing;
using MetricsDuck.Internal;

namespace MetricsDuck.Perf;

internal sealed class ProfileCollector : IMetricsDuckProfileSink
{
    private readonly Lock gate = new();
    private readonly Dictionary<MetricsDuckProfileStage, List<double>> samples = [];

    public void Record(MetricsDuckProfileStage stage, long elapsedTimestampTicks)
    {
        var milliseconds = elapsedTimestampTicks * 1000.0 / Stopwatch.Frequency;
        lock (this.gate)
        {
            if (!this.samples.TryGetValue(stage, out var values))
            {
                values = [];
                this.samples.Add(stage, values);
            }

            values.Add(milliseconds);
        }
    }

    public ProfileSummary Snapshot()
    {
        lock (this.gate)
        {
            var stages = new Dictionary<string, TimingSummary>(StringComparer.Ordinal);
            foreach (var (stage, values) in this.samples.OrderBy(pair => pair.Key))
            {
                stages.Add(stage.ToString(), TimingSummary.From(values));
            }

            return new ProfileSummary { Stages = stages };
        }
    }
}

internal sealed class FailureEventListener : EventListener
{
    private int count;

    public int Count => Volatile.Read(ref this.count);

    protected override void OnEventSourceCreated(EventSource eventSource)
    {
        if (ReferenceEquals(eventSource, MetricsDuckEventSource.Log))
        {
            this.EnableEvents(eventSource, EventLevel.Warning, EventKeywords.All);
        }
    }

    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        _ = Interlocked.Increment(ref this.count);
    }
}
