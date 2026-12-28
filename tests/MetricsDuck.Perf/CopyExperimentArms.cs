using MetricsDuck.Internal;

namespace MetricsDuck.Perf;

internal sealed record CopyExperimentArm(
    string Name,
    string Description,
    DuckDbCopyExperimentOptions? Options,
    bool UseArrowMapStaging = false,
    bool UseOffThreadFlush = false,
    bool UsePrecomputedRowMetadata = false,
    bool UseLazyAppenders = false);

internal static class CopyExperimentArms
{
    private static readonly Dictionary<string, CopyExperimentArm> Arms = new(StringComparer.Ordinal)
    {
        ["default"] = new("default", "Compiled-in defaults: ZSTD codec, default level, threads=16, preserve_insertion_order=true, default row groups.", Options: null),
        ["threads1"] = new("threads1", "SET threads=1; preserve_insertion_order=true.", new DuckDbCopyExperimentOptions { Threads = 1 }),
        ["threads4"] = new("threads4", "SET threads=4; preserve_insertion_order=true.", new DuckDbCopyExperimentOptions { Threads = 4 }),
        ["threads8"] = new("threads8", "SET threads=8; preserve_insertion_order=true.", new DuckDbCopyExperimentOptions { Threads = 8 }),
        ["unordered"] = new("unordered", "SET preserve_insertion_order=false; default threads.", new DuckDbCopyExperimentOptions { PreserveInsertionOrder = false }),
        ["level1"] = new("level1", "COMPRESSION ZSTD, COMPRESSION_LEVEL 1.", new DuckDbCopyExperimentOptions { CompressionLevel = 1 }),
        ["level3"] = new("level3", "COMPRESSION ZSTD, COMPRESSION_LEVEL 3 (explicit control).", new DuckDbCopyExperimentOptions { CompressionLevel = 3 }),
        ["level5"] = new("level5", "COMPRESSION ZSTD, COMPRESSION_LEVEL 5.", new DuckDbCopyExperimentOptions { CompressionLevel = 5 }),
        ["rowgroup10k"] = new("rowgroup10k", "COMPRESSION ZSTD, ROW_GROUP_SIZE 10000.", new DuckDbCopyExperimentOptions { RowGroupSize = 10_000 }),
        ["rowgroup100k"] = new("rowgroup100k", "COMPRESSION ZSTD, ROW_GROUP_SIZE 100000.", new DuckDbCopyExperimentOptions { RowGroupSize = 100_000 }),
        ["unordered-level1"] = new("unordered-level1", "preserve_insertion_order=false + COMPRESSION_LEVEL 1.", new DuckDbCopyExperimentOptions { PreserveInsertionOrder = false, CompressionLevel = 1 }),
        ["threads4-unordered-level1"] = new("threads4-unordered-level1", "threads=4 + preserve_insertion_order=false + COMPRESSION_LEVEL 1.", new DuckDbCopyExperimentOptions { Threads = 4, PreserveInsertionOrder = false, CompressionLevel = 1 }),
        ["threads8-unordered-level1"] = new("threads8-unordered-level1", "threads=8 + preserve_insertion_order=false + COMPRESSION_LEVEL 1.", new DuckDbCopyExperimentOptions { Threads = 8, PreserveInsertionOrder = false, CompressionLevel = 1 }),
        ["arrow-map"] = new("arrow-map", "Experiment-only Arrow appender staging with MAP attribute columns; default COPY options.", Options: null, UseArrowMapStaging: true),
        ["offthread"] = new("offthread", "Experiment-only double-buffered staging with a serialized background flush worker.", Options: null, UseOffThreadFlush: true),
        ["precompute"] = new("precompute", "Experiment-only precomputed per-row byte estimate and partition key during materialization.", Options: null, UsePrecomputedRowMetadata: true),
        ["lazy-appenders"] = new("lazy-appenders", "Experiment-only per-table lazy appender creation; skip appenders for tables with no rows in the batch.", Options: null, UseLazyAppenders: true),
    };

    public static IReadOnlyList<string> Names => Arms.Keys.OrderBy(static name => name, StringComparer.Ordinal).ToArray();

    public static CopyExperimentArm Get(string name)
    {
        if (!Arms.TryGetValue(name, out var arm))
        {
            throw new ArgumentException(
                $"Unknown copy arm '{name}'. Available: {string.Join(", ", Arms.Keys)}.",
                nameof(name));
        }

        return arm;
    }

    public static void AddConfiguration(Dictionary<string, object?> configuration, CopyExperimentArm arm)
    {
        configuration["copyArm"] = arm.Name;
        configuration["copyArmDescription"] = arm.Description;
        configuration["copyThreads"] = arm.Options?.Threads;
        configuration["copyPreserveInsertionOrder"] = arm.Options?.PreserveInsertionOrder;
        configuration["copyRowGroupSize"] = arm.Options?.RowGroupSize;
        configuration["copyCompressionLevel"] = arm.Options?.CompressionLevel;
        configuration["useArrowMapStaging"] = arm.UseArrowMapStaging;
        configuration["useOffThreadFlush"] = arm.UseOffThreadFlush;
        configuration["usePrecomputedRowMetadata"] = arm.UsePrecomputedRowMetadata;
        configuration["useLazyAppenders"] = arm.UseLazyAppenders;
    }
}
