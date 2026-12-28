namespace MetricsDuck.Perf;

internal sealed class BaselineReport
{
    public string Tool { get; init; } = "MetricsDuck.Perf";

    public string GeneratedAtUtc { get; init; } = string.Empty;

    public EnvironmentInfo Environment { get; init; } = new();

    public List<ScenarioResult> Scenarios { get; init; } = [];
}

internal sealed class EnvironmentInfo
{
    public string Framework { get; init; } = string.Empty;

    public string Os { get; init; } = string.Empty;

    public int ProcessorCount { get; init; }

    public bool ServerGc { get; init; }

    public long StopwatchFrequency { get; init; }
}

internal sealed class ScenarioResult
{
    public string Scenario { get; init; } = string.Empty;

    public string Description { get; init; } = string.Empty;

    public Dictionary<string, object?> Configuration { get; init; } = new(StringComparer.Ordinal);

    public int Iterations { get; init; }

    public TimingSummary ProviderForceFlush { get; init; } = new();

    public List<double> ProviderForceFlushSamplesMs { get; init; } = [];

    public double ExporterFinalFlushMs { get; init; }

    public double WallClockMs { get; init; }

    public ProfileSummary Profile { get; init; } = new();

    public RowCounts Rows { get; init; } = new();

    public FileSummary Files { get; init; } = new();

    public ReaderQueryResult ReaderQuery { get; init; } = new();

    public MaintenanceEvidence? Maintenance { get; init; }

    public ResourceUsage Resources { get; init; } = new();

    public int FailureEvents { get; init; }

    public string? DataDirectory { get; init; }
}

internal sealed class ProfileSummary
{
    public Dictionary<string, TimingSummary> Stages { get; init; } = new(StringComparer.Ordinal);
}

internal sealed class TimingSummary
{
    public int Count { get; init; }

    public double TotalMs { get; init; }

    public double MeanMs { get; init; }

    public double P50Ms { get; init; }

    public double P95Ms { get; init; }

    public double P99Ms { get; init; }

    public double MaxMs { get; init; }

    public static TimingSummary From(IReadOnlyList<double> values)
    {
        if (values.Count == 0)
        {
            return new TimingSummary();
        }

        var sorted = values.OrderBy(static value => value).ToArray();
        var total = 0.0;
        foreach (var value in sorted)
        {
            total += value;
        }

        return new TimingSummary
        {
            Count = sorted.Length,
            TotalMs = Round(total),
            MeanMs = Round(total / sorted.Length),
            P50Ms = Round(Percentile(sorted, 0.50)),
            P95Ms = Round(Percentile(sorted, 0.95)),
            P99Ms = Round(Percentile(sorted, 0.99)),
            MaxMs = Round(sorted[^1]),
        };
    }

    public static double Median(IReadOnlyList<double> values)
    {
        return values.Count == 0 ? 0 : Percentile(values.OrderBy(static value => value).ToArray(), 0.50);
    }

    private static double Percentile(double[] sorted, double percentile)
    {
        if (sorted.Length == 1)
        {
            return sorted[0];
        }

        var index = (sorted.Length - 1) * percentile;
        var lower = (int)Math.Floor(index);
        var upper = (int)Math.Ceiling(index);
        if (lower == upper)
        {
            return sorted[lower];
        }

        var fraction = index - lower;
        return sorted[lower] + ((sorted[upper] - sorted[lower]) * fraction);
    }

    private static double Round(double value) => Math.Round(value, 3);
}

internal sealed class RowCounts
{
    public long Points { get; init; }

    public long Histograms { get; init; }

    public long Exemplars { get; init; }

    public long? ExpectedPoints { get; init; }

    public long? ExpectedHistograms { get; init; }

    public long? MinimumExemplars { get; init; }

    public bool Match { get; init; }
}

internal sealed class FileSummary
{
    public int TotalFiles { get; init; }

    public long TotalBytes { get; init; }

    public Dictionary<string, int> FilesByTable { get; init; } = new(StringComparer.Ordinal);

    public Dictionary<string, long> BytesByTable { get; init; } = new(StringComparer.Ordinal);
}

internal sealed class ReaderQueryResult
{
    public string Table { get; init; } = string.Empty;

    public string Sql { get; init; } = string.Empty;

    public List<double> SamplesMs { get; init; } = [];

    public double MedianMs { get; init; }
}

internal sealed class MaintenanceEvidence
{
    public int SeededFiles { get; init; }

    public long SeededBytes { get; init; }

    public long SeededActiveRows { get; init; }

    public int? FilesAfterStartup { get; init; }

    public double? StartupMs { get; init; }

    public double? Pass1Ms { get; init; }

    public int? Pass1CompactedGroups { get; init; }

    public int? Pass1RemovedPartitions { get; init; }

    public double? Pass2Ms { get; init; }

    public int? Pass2CompactedGroups { get; init; }

    public double? CompletionPassMs { get; init; }

    public int? CompletionCompactedGroups { get; init; }

    public int? CompletionRemovedPartitions { get; init; }

    public int? FilesAfter { get; init; }
}

internal sealed class ResourceUsage
{
    public double ProcessCpuMs { get; init; }

    public long AllocatedBytes { get; init; }

    public long WorkingSetBytes { get; init; }

    public long PeakWorkingSetBytes { get; init; }

    public int Gen0Collections { get; init; }

    public int Gen1Collections { get; init; }

    public int Gen2Collections { get; init; }
}
