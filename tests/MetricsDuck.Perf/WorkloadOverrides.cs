namespace MetricsDuck.Perf;

internal sealed record WorkloadOverrides
{
    public int? FlushAgeMs { get; init; }

    public int? FlushRowThreshold { get; init; }

    public long? FlushByteThreshold { get; init; }

    public bool? PartitionByHour { get; init; }

    public int IterationDelayMs { get; init; }

    public bool? EnableBackgroundMaintenance { get; init; }

    public int? CompactionIntervalMs { get; init; }

    public int? CompactionMinAgeMs { get; init; }

    public int? MaxExportBatchSize { get; init; }

    public void ApplyTo(DuckDbMetricExporterOptions options)
    {
        if (this.FlushAgeMs is { } ageMs)
        {
            options.FlushAge = TimeSpan.FromMilliseconds(ageMs);
        }

        if (this.FlushRowThreshold is { } rowThreshold)
        {
            options.FlushRowThreshold = rowThreshold;
        }

        if (this.FlushByteThreshold is { } byteThreshold)
        {
            options.FlushByteThreshold = byteThreshold;
        }

        if (this.PartitionByHour is { } partitionByHour)
        {
            options.PartitionByHour = partitionByHour;
        }

        if (this.EnableBackgroundMaintenance is { } enableMaintenance)
        {
            options.EnableBackgroundMaintenance = enableMaintenance;
        }

        if (this.CompactionIntervalMs is { } compactionIntervalMs)
        {
            options.CompactionInterval = TimeSpan.FromMilliseconds(compactionIntervalMs);
        }

        if (this.CompactionMinAgeMs is { } compactionMinAgeMs)
        {
            options.CompactionMinAge = TimeSpan.FromMilliseconds(compactionMinAgeMs);
        }
    }

    public void AddConfiguration(Dictionary<string, object?> configuration)
    {
        configuration["iterationDelayMs"] = this.IterationDelayMs;
        configuration["overrideEnableBackgroundMaintenance"] = this.EnableBackgroundMaintenance;
        configuration["overrideCompactionIntervalMs"] = this.CompactionIntervalMs;
        configuration["overrideCompactionMinAgeMs"] = this.CompactionMinAgeMs;
        configuration["maxExportBatchSize"] = this.MaxExportBatchSize;
    }
}
