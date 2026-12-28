using System.Globalization;

namespace MetricsDuck.Internal;

/// <summary>
/// Experiment-only COPY tuning. Kept internal so the performance harness can screen settings
/// without expanding the public options surface; production defaults leave this null.
/// </summary>
internal sealed record DuckDbCopyExperimentOptions
{
    public int? Threads { get; init; }

    public bool? PreserveInsertionOrder { get; init; }

    public long? RowGroupSize { get; init; }

    public int? CompressionLevel { get; init; }

    public bool HasAny =>
        this.Threads is not null
        || this.PreserveInsertionOrder is not null
        || this.RowGroupSize is not null
        || this.CompressionLevel is not null;

#pragma warning disable MA0015 // Validate has no parameters; property names are reported as paramName so option errors identify the failing option.
    public void Validate()
    {
        if (this.Threads is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.Threads), this.Threads, "Threads must be positive when set.");
        }

        if (this.RowGroupSize is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(this.RowGroupSize), this.RowGroupSize, "RowGroupSize must be positive when set.");
        }

        if (this.CompressionLevel is < 1 or > 22)
        {
            throw new ArgumentOutOfRangeException(nameof(this.CompressionLevel), this.CompressionLevel, "ZSTD compression level must be between 1 and 22 when set.");
        }
    }
#pragma warning restore MA0015

    public IEnumerable<string> BuildConnectionSetupStatements()
    {
        if (this.Threads is { } threads)
        {
            yield return string.Create(CultureInfo.InvariantCulture, $"SET threads = {threads};");
        }

        if (this.PreserveInsertionOrder is { } preserveInsertionOrder)
        {
            yield return string.Create(
                CultureInfo.InvariantCulture,
                $"SET preserve_insertion_order = {(preserveInsertionOrder ? "true" : "false")};");
        }
    }

    public string BuildCopyOptionsSuffix()
    {
        var suffix = string.Empty;
        if (this.RowGroupSize is { } rowGroupSize)
        {
            suffix += string.Create(CultureInfo.InvariantCulture, $", ROW_GROUP_SIZE {rowGroupSize}");
        }

        if (this.CompressionLevel is { } compressionLevel)
        {
            suffix += string.Create(CultureInfo.InvariantCulture, $", COMPRESSION_LEVEL {compressionLevel}");
        }

        return suffix;
    }
}
