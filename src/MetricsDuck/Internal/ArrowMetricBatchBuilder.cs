using Apache.Arrow;
using Apache.Arrow.Types;

namespace MetricsDuck.Internal;

/// <summary>
/// Builds Arrow record batches for the experiment-only direct-MAP staging path.
/// </summary>
internal static class ArrowMetricBatchBuilder
{
    private static readonly MapType AttributeMapType = new(
        new Field("key", StringType.Default, nullable: false),
        new Field("value", StringType.Default, nullable: true),
        keySorted: false);
    private static readonly ListType DoubleListType = new(new Field("item", DoubleType.Default, nullable: true));
    private static readonly ListType UInt64ListType = new(new Field("item", UInt64Type.Default, nullable: true));
    private static readonly TimestampType TimestampType = new(TimeUnit.Microsecond, "UTC");

    private static readonly Schema PointsSchema = new Schema.Builder()
        .Field(new Field("ts_utc", TimestampType, nullable: false))
        .Field(new Field("metric_name", StringType.Default, nullable: false))
        .Field(new Field("metric_unit", StringType.Default, nullable: true))
        .Field(new Field("instrument_kind", StringType.Default, nullable: false))
        .Field(new Field("temporality", StringType.Default, nullable: true))
        .Field(new Field("value_double", DoubleType.Default, nullable: false))
        .Field(new Field("attributes", AttributeMapType, nullable: true))
        .Field(new Field("resource_attrs", AttributeMapType, nullable: true))
        .Field(new Field("is_overflow", BooleanType.Default, nullable: false))
        .Build();

    private static readonly Schema HistogramsSchema = new Schema.Builder()
        .Field(new Field("ts_utc", TimestampType, nullable: false))
        .Field(new Field("metric_name", StringType.Default, nullable: false))
        .Field(new Field("metric_unit", StringType.Default, nullable: true))
        .Field(new Field("temporality", StringType.Default, nullable: true))
        .Field(new Field("count", UInt64Type.Default, nullable: false))
        .Field(new Field("sum_double", DoubleType.Default, nullable: false))
        .Field(new Field("min_double", DoubleType.Default, nullable: true))
        .Field(new Field("max_double", DoubleType.Default, nullable: true))
        .Field(new Field("explicit_bounds", DoubleListType, nullable: true))
        .Field(new Field("bucket_counts", UInt64ListType, nullable: true))
        .Field(new Field("exp_scale", Int32Type.Default, nullable: true))
        .Field(new Field("exp_zero_count", UInt64Type.Default, nullable: true))
        .Field(new Field("pos_offset", Int32Type.Default, nullable: true))
        .Field(new Field("pos_counts", UInt64ListType, nullable: true))
        .Field(new Field("neg_offset", Int32Type.Default, nullable: true))
        .Field(new Field("neg_counts", UInt64ListType, nullable: true))
        .Field(new Field("attributes", AttributeMapType, nullable: true))
        .Field(new Field("resource_attrs", AttributeMapType, nullable: true))
        .Field(new Field("is_overflow", BooleanType.Default, nullable: false))
        .Build();

    private static readonly Schema ExemplarsSchema = new Schema.Builder()
        .Field(new Field("ts_utc", TimestampType, nullable: false))
        .Field(new Field("metric_name", StringType.Default, nullable: false))
        .Field(new Field("value_double", DoubleType.Default, nullable: false))
        .Field(new Field("trace_id", StringType.Default, nullable: true))
        .Field(new Field("span_id", StringType.Default, nullable: true))
        .Field(new Field("filtered_attributes", AttributeMapType, nullable: true))
        .Build();

    public static RecordBatch BuildPoints(IReadOnlyList<MetricPointRecord> records)
    {
        var timestamps = new TimestampArray.Builder(TimestampType);
        var metricNames = new StringArray.Builder();
        var metricUnits = new StringArray.Builder();
        var instrumentKinds = new StringArray.Builder();
        var temporalities = new StringArray.Builder();
        var values = new DoubleArray.Builder();
        var attributes = new MapArray.Builder(AttributeMapType);
        var resourceAttributes = new MapArray.Builder(AttributeMapType);
        var isOverflows = new BooleanArray.Builder();

        _ = timestamps.Reserve(records.Count);
        _ = metricNames.Reserve(records.Count);
        _ = metricUnits.Reserve(records.Count);
        _ = instrumentKinds.Reserve(records.Count);
        _ = temporalities.Reserve(records.Count);
        _ = values.Reserve(records.Count);
        _ = attributes.Reserve(records.Count);
        _ = resourceAttributes.Reserve(records.Count);
        _ = isOverflows.Reserve(records.Count);
        foreach (var record in records)
        {
            _ = timestamps.Append(record.Timestamp);
            _ = metricNames.Append(record.MetricName);
            AppendNullableString(metricUnits, record.MetricUnit);
            _ = instrumentKinds.Append(record.InstrumentKind);
            AppendNullableString(temporalities, record.Temporality);
            _ = values.Append(record.Value);
            AppendMap(attributes, record.AttributeKeys, record.AttributeValues);
            AppendMap(resourceAttributes, record.ResourceKeys, record.ResourceValues);
            _ = isOverflows.Append(record.IsOverflow);
        }

        return new RecordBatch(
            PointsSchema,
            [
                timestamps.Build(),
                metricNames.Build(),
                metricUnits.Build(),
                instrumentKinds.Build(),
                temporalities.Build(),
                values.Build(),
                attributes.Build(),
                resourceAttributes.Build(),
                isOverflows.Build(),
            ],
            records.Count);
    }

    public static RecordBatch BuildHistograms(IReadOnlyList<HistogramRecord> records)
    {
        var timestamps = new TimestampArray.Builder(TimestampType);
        var metricNames = new StringArray.Builder();
        var metricUnits = new StringArray.Builder();
        var temporalities = new StringArray.Builder();
        var counts = new UInt64Array.Builder();
        var sums = new DoubleArray.Builder();
        var minimums = new DoubleArray.Builder();
        var maximums = new DoubleArray.Builder();
        var explicitBounds = new ListArray.Builder(DoubleType.Default);
        var bucketCounts = new ListArray.Builder(UInt64Type.Default);
        var expScales = new Int32Array.Builder();
        var expZeroCounts = new UInt64Array.Builder();
        var posOffsets = new Int32Array.Builder();
        var posCounts = new ListArray.Builder(UInt64Type.Default);
        var negOffsets = new Int32Array.Builder();
        var negCounts = new ListArray.Builder(UInt64Type.Default);
        var attributes = new MapArray.Builder(AttributeMapType);
        var resourceAttributes = new MapArray.Builder(AttributeMapType);
        var isOverflows = new BooleanArray.Builder();

        _ = timestamps.Reserve(records.Count);
        _ = metricNames.Reserve(records.Count);
        _ = metricUnits.Reserve(records.Count);
        _ = temporalities.Reserve(records.Count);
        _ = counts.Reserve(records.Count);
        _ = sums.Reserve(records.Count);
        _ = minimums.Reserve(records.Count);
        _ = maximums.Reserve(records.Count);
        _ = explicitBounds.Reserve(records.Count);
        _ = bucketCounts.Reserve(records.Count);
        _ = expScales.Reserve(records.Count);
        _ = expZeroCounts.Reserve(records.Count);
        _ = posOffsets.Reserve(records.Count);
        _ = posCounts.Reserve(records.Count);
        _ = negOffsets.Reserve(records.Count);
        _ = negCounts.Reserve(records.Count);
        _ = attributes.Reserve(records.Count);
        _ = resourceAttributes.Reserve(records.Count);
        _ = isOverflows.Reserve(records.Count);
        foreach (var record in records)
        {
            _ = timestamps.Append(record.Timestamp);
            _ = metricNames.Append(record.MetricName);
            AppendNullableString(metricUnits, record.MetricUnit);
            AppendNullableString(temporalities, record.Temporality);
            _ = counts.Append(record.Count);
            _ = sums.Append(record.Sum);
            AppendNullableDouble(minimums, record.Min);
            AppendNullableDouble(maximums, record.Max);
            AppendDoubleList(explicitBounds, record.ExplicitBounds);
            AppendUInt64List(bucketCounts, record.BucketCounts);
            AppendNullableInt32(expScales, record.ExpScale);
            AppendNullableUInt64(expZeroCounts, record.ExpZeroCount);
            AppendNullableInt32(posOffsets, record.PosOffset);
            AppendUInt64List(posCounts, record.PosCounts);
            AppendNullableInt32(negOffsets, record.NegOffset);
            AppendUInt64List(negCounts, record.NegCounts);
            AppendMap(attributes, record.AttributeKeys, record.AttributeValues);
            AppendMap(resourceAttributes, record.ResourceKeys, record.ResourceValues);
            _ = isOverflows.Append(record.IsOverflow);
        }

        return new RecordBatch(
            HistogramsSchema,
            [
                timestamps.Build(),
                metricNames.Build(),
                metricUnits.Build(),
                temporalities.Build(),
                counts.Build(),
                sums.Build(),
                minimums.Build(),
                maximums.Build(),
                explicitBounds.Build(),
                bucketCounts.Build(),
                expScales.Build(),
                expZeroCounts.Build(),
                posOffsets.Build(),
                posCounts.Build(),
                negOffsets.Build(),
                negCounts.Build(),
                attributes.Build(),
                resourceAttributes.Build(),
                isOverflows.Build(),
            ],
            records.Count);
    }

    public static RecordBatch BuildExemplars(IReadOnlyList<ExemplarRecord> records)
    {
        var timestamps = new TimestampArray.Builder(TimestampType);
        var metricNames = new StringArray.Builder();
        var values = new DoubleArray.Builder();
        var traceIds = new StringArray.Builder();
        var spanIds = new StringArray.Builder();
        var filteredAttributes = new MapArray.Builder(AttributeMapType);

        _ = timestamps.Reserve(records.Count);
        _ = metricNames.Reserve(records.Count);
        _ = values.Reserve(records.Count);
        _ = traceIds.Reserve(records.Count);
        _ = spanIds.Reserve(records.Count);
        _ = filteredAttributes.Reserve(records.Count);
        foreach (var record in records)
        {
            _ = timestamps.Append(record.Timestamp);
            _ = metricNames.Append(record.MetricName);
            _ = values.Append(record.Value);
            AppendNullableString(traceIds, record.TraceId);
            AppendNullableString(spanIds, record.SpanId);
            AppendMap(filteredAttributes, record.FilteredKeys, record.FilteredValues);
        }

        return new RecordBatch(
            ExemplarsSchema,
            [
                timestamps.Build(),
                metricNames.Build(),
                values.Build(),
                traceIds.Build(),
                spanIds.Build(),
                filteredAttributes.Build(),
            ],
            records.Count);
    }

    private static void AppendNullableString(StringArray.Builder builder, string? value)
    {
        if (value is null)
        {
            _ = builder.AppendNull();
        }
        else
        {
            _ = builder.Append(value);
        }
    }

    private static void AppendNullableDouble(DoubleArray.Builder builder, double? value)
    {
        if (value is null)
        {
            _ = builder.AppendNull();
        }
        else
        {
            _ = builder.Append(value.Value);
        }
    }

    private static void AppendNullableInt32(Int32Array.Builder builder, int? value)
    {
        if (value is null)
        {
            _ = builder.AppendNull();
        }
        else
        {
            _ = builder.Append(value.Value);
        }
    }

    private static void AppendNullableUInt64(UInt64Array.Builder builder, ulong? value)
    {
        if (value is null)
        {
            _ = builder.AppendNull();
        }
        else
        {
            _ = builder.Append(value.Value);
        }
    }

    private static void AppendDoubleList(ListArray.Builder builder, double[]? values)
    {
        if (values is null)
        {
            _ = builder.AppendNull();
            return;
        }

        _ = builder.Append();
        var valueBuilder = (DoubleArray.Builder)builder.ValueBuilder;
        _ = valueBuilder.Reserve(values.Length);
        foreach (var value in values)
        {
            _ = valueBuilder.Append(value);
        }
    }

    private static void AppendUInt64List(ListArray.Builder builder, ulong[]? values)
    {
        if (values is null)
        {
            _ = builder.AppendNull();
            return;
        }

        _ = builder.Append();
        var valueBuilder = (UInt64Array.Builder)builder.ValueBuilder;
        _ = valueBuilder.Reserve(values.Length);
        foreach (var value in values)
        {
            _ = valueBuilder.Append(value);
        }
    }

    private static void AppendMap(MapArray.Builder builder, string[] keys, string[] values)
    {
        _ = builder.Append();
        var keyBuilder = (StringArray.Builder)builder.KeyBuilder;
        var valueBuilder = (StringArray.Builder)builder.ValueBuilder;
        _ = keyBuilder.Reserve(keys.Length);
        _ = valueBuilder.Reserve(values.Length);
        for (var i = 0; i < keys.Length; i++)
        {
            _ = keyBuilder.Append(keys[i]);
            _ = valueBuilder.Append(values[i]);
        }
    }
}
