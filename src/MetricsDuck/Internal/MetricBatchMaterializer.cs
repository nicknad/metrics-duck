using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

namespace MetricsDuck.Internal;

/// <summary>
/// Materializes everything needed from a <see cref="Batch{T}"/> synchronously. The OpenTelemetry SDK only
/// guarantees that metrics and metric points are valid for the duration of <c>Export</c>, so no SDK-owned
/// references are retained after this method returns.
/// </summary>
internal static class MetricBatchMaterializer
{
    public static MetricBatch Materialize(in Batch<Metric> batch, Resource resource, bool includeExemplars)
    {
        var target = new MetricBatch();
        var resourceTags = AttributeNormalizer.Copy(resource);

        foreach (var metric in batch)
        {
            var metricType = metric.MetricType;
            if (!IsSupported(metricType))
            {
                continue;
            }

            var instrumentKind = metricType.ToString();
            var temporality = FormatTemporality(metric.Temporality);

            foreach (ref readonly var point in metric.GetMetricPoints())
            {
                var timestamp = point.EndTime.ToUniversalTime();
                var tags = AttributeNormalizer.Copy(point.Tags);
                var isOverflow = AttributeNormalizer.IsOverflow(tags.Keys, tags.Values);
                var collectExemplars = true;

                switch (metricType)
                {
                    case MetricType.LongSum or MetricType.LongSumNonMonotonic:
                        target.Add(CreatePoint(metric, timestamp, instrumentKind, temporality, point.GetSumLong(), tags, resourceTags, isOverflow));
                        break;

                    case MetricType.DoubleSum or MetricType.DoubleSumNonMonotonic:
                        target.Add(CreatePoint(metric, timestamp, instrumentKind, temporality, point.GetSumDouble(), tags, resourceTags, isOverflow));
                        break;

                    case MetricType.LongGauge:
                        target.Add(CreatePoint(metric, timestamp, instrumentKind, temporality, point.GetGaugeLastValueLong(), tags, resourceTags, isOverflow));
                        break;

                    case MetricType.DoubleGauge:
                        target.Add(CreatePoint(metric, timestamp, instrumentKind, temporality, point.GetGaugeLastValueDouble(), tags, resourceTags, isOverflow));
                        break;

                    case MetricType.Histogram:
                        collectExemplars = AppendExplicitHistogram(target, metric, timestamp, temporality, in point, tags, resourceTags, isOverflow);
                        break;

                    case MetricType.ExponentialHistogram:
                        collectExemplars = AppendExponentialHistogram(target, metric, timestamp, temporality, in point, tags, resourceTags, isOverflow);
                        break;
                }

                if (includeExemplars && collectExemplars)
                {
                    AppendExemplars(target, metric.Name, metricType, in point);
                }
            }
        }

        return target;
    }

    private static bool IsSupported(MetricType metricType) => metricType is
        MetricType.LongSum or
        MetricType.DoubleSum or
        MetricType.LongGauge or
        MetricType.DoubleGauge or
        MetricType.Histogram or
        MetricType.ExponentialHistogram or
        MetricType.LongSumNonMonotonic or
        MetricType.DoubleSumNonMonotonic;

    private static string? FormatTemporality(AggregationTemporality temporality) => temporality switch
    {
        AggregationTemporality.Cumulative => "Cumulative",
        AggregationTemporality.Delta => "Delta",
        _ => null,
    };

    private static MetricPointRecord CreatePoint(
        Metric metric,
        DateTimeOffset timestamp,
        string instrumentKind,
        string? temporality,
        double value,
        (string[] Keys, string[] Values) tags,
        (string[] Keys, string[] Values) resourceTags,
        bool isOverflow)
    {
        return new MetricPointRecord(
            timestamp,
            metric.Name,
            metric.Unit,
            instrumentKind,
            temporality,
            value,
            tags.Keys,
            tags.Values,
            resourceTags.Keys,
            resourceTags.Values,
            isOverflow);
    }

    private static bool AppendExplicitHistogram(
        MetricBatch target,
        Metric metric,
        DateTimeOffset timestamp,
        string? temporality,
        in MetricPoint point,
        (string[] Keys, string[] Values) tags,
        (string[] Keys, string[] Values) resourceTags,
        bool isOverflow)
    {
        var count = point.GetHistogramCount();
        if (count == 0)
        {
            // Zero-observation histogram points are not written: they carry no distribution information
            // and would add all-zero rows to count, sum, average, and quantile queries.
            return false;
        }

        var sum = point.GetHistogramSum();
        double? min = null;
        double? max = null;
        if (point.TryGetHistogramMinMaxValues(out var observedMin, out var observedMax))
        {
            min = observedMin;
            max = observedMax;
        }

        // The SDK exposes N explicit bounds as N+1 buckets: each finite bound plus the trailing +Inf bucket.
        var explicitBounds = new List<double>();
        var bucketCounts = new List<ulong>();
        foreach (var bucket in point.GetHistogramBuckets())
        {
            if (!double.IsPositiveInfinity(bucket.ExplicitBound))
            {
                explicitBounds.Add(bucket.ExplicitBound);
            }

            bucketCounts.Add((ulong)bucket.BucketCount);
        }

        target.Add(new HistogramRecord(
            timestamp,
            metric.Name,
            metric.Unit,
            temporality,
            (ulong)count,
            sum,
            min,
            max,
            explicitBounds.ToArray(),
            bucketCounts.ToArray(),
            ExpScale: null,
            ExpZeroCount: null,
            PosOffset: null,
            PosCounts: null,
            NegOffset: null,
            NegCounts: null,
            tags.Keys,
            tags.Values,
            resourceTags.Keys,
            resourceTags.Values,
            isOverflow));

        return true;
    }

    private static bool AppendExponentialHistogram(
        MetricBatch target,
        Metric metric,
        DateTimeOffset timestamp,
        string? temporality,
        in MetricPoint point,
        (string[] Keys, string[] Values) tags,
        (string[] Keys, string[] Values) resourceTags,
        bool isOverflow)
    {
        var count = point.GetHistogramCount();
        if (count == 0)
        {
            return false;
        }

        var sum = point.GetHistogramSum();
        double? min = null;
        double? max = null;
        if (point.TryGetHistogramMinMaxValues(out var observedMin, out var observedMax))
        {
            min = observedMin;
            max = observedMax;
        }

        var data = point.GetExponentialHistogramData();
        var positiveCounts = new List<ulong>();
        foreach (var bucketCount in data.PositiveBuckets)
        {
            positiveCounts.Add((ulong)bucketCount);
        }

        // OpenTelemetry .NET does not publicly expose negative exponential buckets (or their offset),
        // so neg_offset/neg_counts remain NULL. The zero bucket is preserved in exp_zero_count.
        target.Add(new HistogramRecord(
            timestamp,
            metric.Name,
            metric.Unit,
            temporality,
            (ulong)count,
            sum,
            min,
            max,
            ExplicitBounds: null,
            BucketCounts: null,
            data.Scale,
            (ulong)data.ZeroCount,
            data.PositiveBuckets.Offset,
            positiveCounts.ToArray(),
            NegOffset: null,
            NegCounts: null,
            tags.Keys,
            tags.Values,
            resourceTags.Keys,
            resourceTags.Values,
            isOverflow));

        return true;
    }

    private static void AppendExemplars(MetricBatch target, string metricName, MetricType metricType, in MetricPoint point)
    {
        if (!point.TryGetExemplars(out var exemplars))
        {
            return;
        }

        var usesLongValue = metricType is MetricType.LongSum or MetricType.LongGauge or MetricType.LongSumNonMonotonic;

        foreach (ref readonly var exemplar in exemplars)
        {
            var filteredTags = AttributeNormalizer.Copy(exemplar.FilteredTags);
            var traceId = exemplar.TraceId == default ? null : exemplar.TraceId.ToHexString();
            var spanId = exemplar.SpanId == default ? null : exemplar.SpanId.ToHexString();
            var value = usesLongValue ? exemplar.LongValue : exemplar.DoubleValue;

            target.Add(new ExemplarRecord(
                exemplar.Timestamp.ToUniversalTime(),
                metricName,
                value,
                traceId,
                spanId,
                filteredTags.Keys,
                filteredTags.Values));
        }
    }
}
