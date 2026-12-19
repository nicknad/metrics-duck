namespace MetricsDuck.Internal;

internal sealed class MaintenanceReport
{
    public int CompactedGroups { get; internal set; }

    public int RemovedPartitions { get; internal set; }

    public int RestoredFragments { get; internal set; }

    internal bool Canceled { get; set; }

    internal FailureInfo? Failure { get; set; }
}
