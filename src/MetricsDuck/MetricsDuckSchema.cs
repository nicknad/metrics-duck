namespace MetricsDuck;

/// <summary>
/// Stable identifiers for the MetricsDuck on-disk dataset schema and file layout.
/// </summary>
/// <remarks>
/// Table and column names and the Hive partition column names are the version 1 data contract.
/// The exporter records the schema version in a <c>.metricsduck.schema.json</c> marker file at the
/// dataset root and rejects datasets written with an unsupported schema version.
/// </remarks>
public static class MetricsDuckSchema
{
    /// <summary>
    /// The dataset schema version written by this library version.
    /// </summary>
    public const int SchemaVersion = 1;

    /// <summary>
    /// The name of the schema marker file stored at the dataset root.
    /// </summary>
    public const string SchemaFileName = ".metricsduck.schema.json";

    /// <summary>
    /// The name of the exclusive writer lock file stored at the dataset root.
    /// </summary>
    public const string WriterLockFileName = ".metricsduck.writer.lock";

    /// <summary>
    /// Table directory and Parquet table names.
    /// </summary>
    public static class Tables
    {
        /// <summary>Scalar metric points table.</summary>
        public const string MetricPoints = "otel_metric_points";

        /// <summary>Explicit and exponential histogram table.</summary>
        public const string Histograms = "otel_histograms";

        /// <summary>Optional exemplar table.</summary>
        public const string Exemplars = "otel_exemplars";
    }

    /// <summary>
    /// Column names present in the published Parquet tables and Hive partitions.
    /// </summary>
    public static class Columns
    {
        /// <summary>Metric point or exemplar UTC timestamp.</summary>
        public const string TsUtc = "ts_utc";

        /// <summary>Metric name.</summary>
        public const string MetricName = "metric_name";

        /// <summary>Metric unit.</summary>
        public const string MetricUnit = "metric_unit";

        /// <summary>Metric instrument kind, for metric points.</summary>
        public const string InstrumentKind = "instrument_kind";

        /// <summary>Aggregation temporality.</summary>
        public const string Temporality = "temporality";

        /// <summary>Scalar or exemplar numeric value.</summary>
        public const string ValueDouble = "value_double";

        /// <summary>Normalized measurement attributes map.</summary>
        public const string Attributes = "attributes";

        /// <summary>Normalized resource attributes map.</summary>
        public const string ResourceAttrs = "resource_attrs";

        /// <summary>Whether the point is a cardinality-overflow aggregate.</summary>
        public const string IsOverflow = "is_overflow";

        /// <summary>UTC date Hive partition column.</summary>
        public const string Date = "date";

        /// <summary>UTC hour Hive partition column.</summary>
        public const string Hour = "hour";

        /// <summary>Histogram observation count.</summary>
        public const string Count = "count";

        /// <summary>Histogram observation sum.</summary>
        public const string SumDouble = "sum_double";

        /// <summary>Histogram minimum observation.</summary>
        public const string MinDouble = "min_double";

        /// <summary>Histogram maximum observation.</summary>
        public const string MaxDouble = "max_double";

        /// <summary>Explicit histogram finite bucket bounds.</summary>
        public const string ExplicitBounds = "explicit_bounds";

        /// <summary>Explicit histogram bucket counts.</summary>
        public const string BucketCounts = "bucket_counts";

        /// <summary>Exponential histogram scale.</summary>
        public const string ExpScale = "exp_scale";

        /// <summary>Exponential histogram zero bucket count.</summary>
        public const string ExpZeroCount = "exp_zero_count";

        /// <summary>Exponential histogram positive bucket offset.</summary>
        public const string PosOffset = "pos_offset";

        /// <summary>Exponential histogram positive bucket counts.</summary>
        public const string PosCounts = "pos_counts";

        /// <summary>Exponential histogram negative bucket offset.</summary>
        public const string NegOffset = "neg_offset";

        /// <summary>Exponential histogram negative bucket counts.</summary>
        public const string NegCounts = "neg_counts";

        /// <summary>Exemplar trace id.</summary>
        public const string TraceId = "trace_id";

        /// <summary>Exemplar span id.</summary>
        public const string SpanId = "span_id";

        /// <summary>Exemplar filtered attributes map.</summary>
        public const string FilteredAttributes = "filtered_attributes";
    }
}
