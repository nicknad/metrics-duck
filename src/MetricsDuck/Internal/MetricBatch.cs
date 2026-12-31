namespace MetricsDuck.Internal;

internal enum MetricTable
{
    MetricPoints,
    Histograms,
    Exemplars,
}

internal static class MetricTableNames
{
    public const string MetricPoints = MetricsDuckSchema.Tables.MetricPoints;
    public const string Histograms = MetricsDuckSchema.Tables.Histograms;
    public const string Exemplars = MetricsDuckSchema.Tables.Exemplars;

    public static string ToDirectoryName(this MetricTable table) => table switch
    {
        MetricTable.MetricPoints => MetricPoints,
        MetricTable.Histograms => Histograms,
        MetricTable.Exemplars => Exemplars,
        _ => throw new ArgumentOutOfRangeException(nameof(table), table, "Unknown metric table."),
    };

    // Maintenance always covers all three tables, even when IncludeExemplars is currently false,
    // so previously written exemplar partitions are still recovered, compacted, and expired.
    public static IReadOnlyList<MetricTable> All() =>
        [MetricTable.MetricPoints, MetricTable.Histograms, MetricTable.Exemplars];
}

internal readonly record struct PartitionKey(MetricTable Table, DateOnly Date, int? Hour)
{
    public static PartitionKey From(MetricTable table, DateTimeOffset timestamp, bool partitionByHour)
    {
        var utc = timestamp.ToUniversalTime();
        return new PartitionKey(
            table,
            DateOnly.FromDateTime(utc.UtcDateTime),
            partitionByHour ? utc.Hour : null);
    }
}

internal sealed record MetricPointRecord(
    DateTimeOffset Timestamp,
    string MetricName,
    string? MetricUnit,
    string InstrumentKind,
    string? Temporality,
    double Value,
    string[] AttributeKeys,
    string[] AttributeValues,
    string[] ResourceKeys,
    string[] ResourceValues,
    bool IsOverflow)
{
    public long EstimatedBytes { get; set; }

    public PartitionKey? Partition { get; set; }
}

internal sealed record HistogramRecord(
    DateTimeOffset Timestamp,
    string MetricName,
    string? MetricUnit,
    string? Temporality,
    ulong Count,
    double Sum,
    double? Min,
    double? Max,
    double[]? ExplicitBounds,
    ulong[]? BucketCounts,
    int? ExpScale,
    ulong? ExpZeroCount,
    int? PosOffset,
    ulong[]? PosCounts,
    int? NegOffset,
    ulong[]? NegCounts,
    string[] AttributeKeys,
    string[] AttributeValues,
    string[] ResourceKeys,
    string[] ResourceValues,
    bool IsOverflow)
{
    public long EstimatedBytes { get; set; }

    public PartitionKey? Partition { get; set; }
}

internal sealed record ExemplarRecord(
    DateTimeOffset Timestamp,
    string MetricName,
    double Value,
    string? TraceId,
    string? SpanId,
    string[] FilteredKeys,
    string[] FilteredValues)
{
    public long EstimatedBytes { get; set; }

    public PartitionKey? Partition { get; set; }
}

internal sealed class MetricBatch
{
    public List<MetricPointRecord> Points { get; } = [];

    public List<HistogramRecord> Histograms { get; } = [];

    public List<ExemplarRecord> Exemplars { get; } = [];

    public long EstimatedBytes { get; private set; }

    public int TotalRows => this.Points.Count + this.Histograms.Count + this.Exemplars.Count;

    public bool IsEmpty => this.TotalRows == 0;

    // Aggregated at batch-add time (where IsOverflow is already computed) so the exporter can
    // publish one EventCounter increment per batch instead of per-row work in the materializer.
    public int OverflowRows { get; private set; }

    public void Add(MetricPointRecord record)
    {
        var estimatedBytes = ByteEstimate.For(record);
        record.EstimatedBytes = estimatedBytes;
        this.Points.Add(record);
        this.EstimatedBytes += estimatedBytes;
        if (record.IsOverflow)
        {
            this.OverflowRows++;
        }
    }

    public void Add(HistogramRecord record)
    {
        var estimatedBytes = ByteEstimate.For(record);
        record.EstimatedBytes = estimatedBytes;
        this.Histograms.Add(record);
        this.EstimatedBytes += estimatedBytes;
        if (record.IsOverflow)
        {
            this.OverflowRows++;
        }
    }

    public void Add(ExemplarRecord record)
    {
        var estimatedBytes = ByteEstimate.For(record);
        record.EstimatedBytes = estimatedBytes;
        this.Exemplars.Add(record);
        this.EstimatedBytes += estimatedBytes;
    }
}

/// <summary>
/// A deliberately conservative estimate of the payload held by the in-memory staging database.
/// It is used for flush and backpressure decisions, not for reporting exact process memory.
/// </summary>
internal static class ByteEstimate
{
    private const long RowOverhead = 64;

    public static long For(MetricPointRecord record)
    {
        return RowOverhead
            + StringBytes(record.MetricName)
            + StringBytes(record.MetricUnit)
            + StringBytes(record.InstrumentKind)
            + StringBytes(record.Temporality)
            + PairsBytes(record.AttributeKeys, record.AttributeValues)
            + PairsBytes(record.ResourceKeys, record.ResourceValues);
    }

    public static long For(HistogramRecord record)
    {
        return RowOverhead
            + StringBytes(record.MetricName)
            + StringBytes(record.MetricUnit)
            + StringBytes(record.Temporality)
            + ArrayBytes(record.ExplicitBounds?.Length, sizeof(double))
            + ArrayBytes(record.BucketCounts?.Length, sizeof(ulong))
            + ArrayBytes(record.PosCounts?.Length, sizeof(ulong))
            + ArrayBytes(record.NegCounts?.Length, sizeof(ulong))
            + PairsBytes(record.AttributeKeys, record.AttributeValues)
            + PairsBytes(record.ResourceKeys, record.ResourceValues);
    }

    public static long For(ExemplarRecord record)
    {
        return RowOverhead
            + StringBytes(record.MetricName)
            + StringBytes(record.TraceId)
            + StringBytes(record.SpanId)
            + PairsBytes(record.FilteredKeys, record.FilteredValues);
    }

    private static long StringBytes(string? value) => value is null ? 0 : ((long)value.Length * sizeof(char)) + 8;

    private static long PairsBytes(string[] keys, string[] values)
    {
        long bytes = 16;
        for (var i = 0; i < keys.Length; i++)
        {
            bytes += StringBytes(keys[i]) + StringBytes(values[i]);
        }

        return bytes;
    }

    private static long ArrayBytes(int? length, int elementSize) => length is null ? 0 : 16 + ((long)length.Value * elementSize);
}
