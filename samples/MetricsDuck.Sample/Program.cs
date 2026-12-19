using System.Diagnostics;
using System.Globalization;
using Microsoft.AspNetCore.Hosting.StaticWebAssets;
using MetricsDuck;
using MetricsDuck.Sample;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

var simulate = HasFlag(args, "--simulate");
var dump = HasFlag(args, "--dump");
var dataDirectory = Path.GetFullPath(
    GetOption(args, "--data-dir") ?? Path.Combine(Directory.GetCurrentDirectory(), "App_Data", "metrics"));

if (dump)
{
    return DataDump.Run(dataDirectory);
}

var builder = WebApplication.CreateBuilder(args);
StaticWebAssetsLoader.UseStaticWebAssets(builder.Environment, builder.Configuration);

builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Logging.AddFilter("MetricsDuck.Sample", LogLevel.Information);
builder.Logging.AddFilter("Microsoft.Hosting.Lifetime", LogLevel.Information);
builder.Logging.AddFilter("System.Net.Http.HttpClient", LogLevel.Warning);

builder.Services.AddSingleton<OrderMetrics>();
if (simulate)
{
    builder.Services.AddHttpClient();
    builder.Services.AddHostedService<TrafficSimulator>();
}

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddSource(OrderMetrics.ActivitySourceName)
        .AddAspNetCoreInstrumentation())
    .WithMetrics(metrics => metrics
        .AddMeter(OrderMetrics.MeterName)
        .AddAspNetCoreInstrumentation()
        // Exemplars are off by default in OpenTelemetry .NET; record them for sampled traces.
        .SetExemplarFilter(ExemplarFilterType.TraceBased)
        .AddView(OrderMetrics.PaymentDurationName, new ExplicitBucketHistogramConfiguration
        {
            Boundaries = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000],
        })
        // Four normalized channels × three statuses = twelve series; cap defensively.
        .AddView(OrderMetrics.OrdersCreatedName, new MetricStreamConfiguration { CardinalityLimit = 24 })
        // Deliberately small limit so the cardinality demo metric overflows and
        // produces `otel.metric.overflow = true` / `is_overflow = true` rows.
        .AddView(OrderMetrics.CatalogViewsName, new MetricStreamConfiguration { CardinalityLimit = 5 })
        .AddDuckDbExporter(options =>
        {
            options.DataDirectory = dataDirectory;
            options.ExportIntervalMilliseconds = 2_000;
            options.ExportTimeoutMilliseconds = 10_000;
            options.TemporalityPreference = MetricReaderTemporalityPreference.Delta;
            options.FlushAge = TimeSpan.FromSeconds(5);
        }));

var app = builder.Build();

app.MapStaticAssets();
app.MapDashboard(dataDirectory);

app.MapGet("/", () => Results.Ok(new
{
    name = "MetricsDuck.Sample",
    dataDirectory,
    endpoints = new[] { "POST /orders", "GET /orders/{id}", "GET /health", "GET /dashboard" },
}));

app.MapGet("/health", () => Results.Ok(new { status = "ok" }));

app.MapPost("/orders", async (OrderRequest? request, OrderMetrics metrics) =>
{
    var channel = NormalizeChannel(request?.Channel);
    if (request is null || request.Amount <= 0)
    {
        metrics.RecordOrder(channel, "rejected");
        return Results.BadRequest(new { error = "Amount must be positive." });
    }

    var itemId = request.ItemId is > 0 ? request.ItemId.Value : Random.Shared.Next(1, 5_001);
    var provider = channel switch
    {
        "mobile" => "adyen",
        "partner" => "paypal",
        _ => "stripe",
    };

    // Most payments are fast; a small tail makes the histogram buckets interesting.
    var delayMilliseconds = Random.Shared.NextDouble() < 0.05
        ? Random.Shared.Next(300, 1_500)
        : Random.Shared.Next(5, 120);

    metrics.PaymentStarted();
    var stopwatch = Stopwatch.StartNew();
    try
    {
        await Task.Delay(delayMilliseconds).ConfigureAwait(false);
    }
    finally
    {
        stopwatch.Stop();
        metrics.PaymentFinished();
    }

    var approved = Random.Shared.NextDouble() < 0.97;
    var outcome = approved ? "approved" : "declined";
    metrics.RecordPayment(stopwatch.Elapsed.TotalMilliseconds, provider, outcome);
    metrics.RecordOrder(channel, approved ? "accepted" : "failed");

    var orderId = Random.Shared.Next(1, 100_000);
    return approved
        ? Results.Created($"/orders/{orderId}", new { orderId, itemId, status = "accepted" })
        : Results.Json(new { orderId, itemId, status = "declined" }, statusCode: StatusCodes.Status409Conflict);
});

app.MapGet("/orders/{id:int}", (int id, OrderMetrics metrics) =>
{
    // Distinct item ids are deliberately many; the view caps this metric's cardinality.
    var itemId = (id % 5_000) + 1;
    metrics.RecordCatalogView(itemId);
    return Results.Ok(new { orderId = id, itemId, status = "accepted" });
});

Console.WriteLine($"MetricsDuck sample writing Parquet to: {dataDirectory}");
Console.WriteLine("Dashboard: /dashboard/");
if (simulate)
{
    Console.WriteLine("Traffic simulation is enabled; posting simulated orders to this process.");
}

await app.RunAsync().ConfigureAwait(false);
return 0;

static string NormalizeChannel(string? channel)
{
    if (string.IsNullOrWhiteSpace(channel))
    {
        return "web";
    }

    return channel.Trim().ToLowerInvariant() switch
    {
        "web" => "web",
        "mobile" => "mobile",
        "partner" => "partner",
        _ => "other",
    };
}

static bool HasFlag(string[] arguments, string flag) =>
    arguments.Contains(flag, StringComparer.OrdinalIgnoreCase);

static string? GetOption(string[] arguments, string name)
{
    for (var i = 0; i < arguments.Length; i++)
    {
        if (string.Equals(arguments[i], name, StringComparison.OrdinalIgnoreCase))
        {
            return i + 1 < arguments.Length ? arguments[i + 1] : null;
        }

        if (arguments[i].StartsWith(name + "=", StringComparison.OrdinalIgnoreCase))
        {
            return arguments[i][(name.Length + 1)..];
        }
    }

    return null;
}
