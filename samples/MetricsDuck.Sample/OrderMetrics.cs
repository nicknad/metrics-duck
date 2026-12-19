using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace MetricsDuck.Sample;

internal sealed record OrderRequest(string? Channel, int? ItemId, decimal Amount);

/// <summary>
/// Custom meters and instruments for the sample service. Every instrument maps to a column
/// family in the exported Parquet tables.
/// </summary>
internal sealed class OrderMetrics : IDisposable
{
    public const string MeterName = "MetricsDuck.Sample";
    public const string ActivitySourceName = "MetricsDuck.Sample";
    public const string OrdersCreatedName = "sample.orders.created";
    public const string PaymentDurationName = "sample.payment.duration";
    public const string CatalogViewsName = "sample.catalog.views";

    private readonly Meter meter = new(MeterName, "1.0.0");
    private readonly Counter<long> ordersCreated;
    private readonly UpDownCounter<long> paymentsInFlight;
    private readonly Histogram<double> paymentDuration;
    private readonly Counter<long> catalogViews;
    private readonly ObservableGauge<long> activePayments;
    private long activePaymentCount;

    public OrderMetrics()
    {
        ordersCreated = meter.CreateCounter<long>(
            OrdersCreatedName,
            unit: "{order}",
            description: "Number of simulated orders processed, tagged with channel and status.");
        paymentsInFlight = meter.CreateUpDownCounter<long>(
            "sample.payments.in_flight",
            unit: "{payment}",
            description: "Payments currently being processed.");
        paymentDuration = meter.CreateHistogram<double>(
            PaymentDurationName,
            unit: "ms",
            description: "Simulated payment processing duration.");
        catalogViews = meter.CreateCounter<long>(
            CatalogViewsName,
            unit: "{view}",
            description: "Catalog item views; high-cardinality item.id tag demonstrates cardinality overflow.");
        activePayments = meter.CreateObservableGauge(
            "sample.payments.active",
            () => Volatile.Read(ref activePaymentCount),
            unit: "{payment}",
            description: "Gauge of active payments being processed.");
    }

    public ActivitySource ActivitySource { get; } = new(ActivitySourceName);

    public void RecordOrder(string channel, string status)
    {
        ordersCreated.Add(1,
            new KeyValuePair<string, object?>("order.channel", channel),
            new KeyValuePair<string, object?>("order.status", status));
    }

    public void PaymentStarted()
    {
        Interlocked.Increment(ref activePaymentCount);
        paymentsInFlight.Add(1);
    }

    public void PaymentFinished()
    {
        Interlocked.Decrement(ref activePaymentCount);
        paymentsInFlight.Add(-1);
    }

    public void RecordPayment(double durationMilliseconds, string provider, string outcome)
    {
        paymentDuration.Record(durationMilliseconds,
            new KeyValuePair<string, object?>("payment.provider", provider),
            new KeyValuePair<string, object?>("payment.outcome", outcome));
    }

    public void RecordCatalogView(int itemId)
    {
        catalogViews.Add(1, new KeyValuePair<string, object?>("item.id", itemId));
    }

    public void Dispose()
    {
        ActivitySource.Dispose();
        meter.Dispose();
    }
}
