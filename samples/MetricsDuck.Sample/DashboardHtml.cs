using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;

namespace MetricsDuck.Sample;

/// <summary>
/// Server-side HTML rendering for the htmx dashboard fragment. HTML panels (KPIs, bars, tables)
/// are rendered here; chart data rides along as embedded JSON and is hydrated by ECharts.
/// </summary>
internal static class DashboardHtml
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static string RenderFragment(DashboardSnapshot snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        var sb = new StringBuilder();

        AppendStatusStrip(sb, snapshot);
        AppendKpis(sb, snapshot);

        var chartData = new
        {
            snapshot.WindowStartedAtMs,
            snapshot.WindowEndedAtMs,
            snapshot.WindowMinutes,
            snapshot.BucketSeconds,
            snapshot.HasData,
            snapshot.RequestSeries,
            snapshot.HttpLatencySeries,
            snapshot.PaymentLatencySeries,
            snapshot.ActivePaymentsSeries,
        };
        sb.Append("<script type=\"application/json\" id=\"chart-data\">")
            .Append(JsonSerializer.Serialize(chartData, JsonOptions))
            .AppendLine("</script>");

        sb.AppendLine("<section class=\"grid\">");
        AppendRequestsCard(sb, snapshot);
        AppendOrdersCard(sb, snapshot);
        AppendLatencyCard(sb, snapshot);
        AppendDistributionCard(sb, snapshot);
        AppendActivePaymentsCard(sb, snapshot);
        AppendExemplarsCard(sb, snapshot);
        AppendDatasetCard(sb, snapshot);
        sb.AppendLine("</section>");
        sb.AppendLine("<footer class=\"footer-note\">Read-only in-memory DuckDB over Parquet · times shown in UTC · auto-refresh every 5 s</footer>");
        return sb.ToString();
    }

    public static string RenderError(string message) =>
        "<div class=\"error-banner\" role=\"alert\"><strong>Dashboard refresh failed.</strong> " +
        E(message) +
        " Retrying every 5 seconds.</div>";

    private static void AppendStatusStrip(StringBuilder sb, DashboardSnapshot snapshot)
    {
        string badgeClass;
        string badgeText;
        if (!snapshot.HasData)
        {
            badgeClass = "muted";
            badgeText = "Waiting for first flush";
        }
        else if (snapshot.DataAgeSeconds is not { } age)
        {
            badgeClass = "muted";
            badgeText = "No timestamps yet";
        }
        else if (age <= 20)
        {
            badgeClass = "live";
            badgeText = $"Live · {FormatAge(age)} behind";
        }
        else if (age <= 90)
        {
            badgeClass = "stale";
            badgeText = $"Stale · {FormatAge(age)} behind";
        }
        else
        {
            badgeClass = "bad";
            badgeText = $"Offline? · {FormatAge(age)} behind";
        }

        sb.AppendLine("<div class=\"status-strip\">");
        sb.Append("<span class=\"badge badge-").Append(badgeClass).Append("\"><span class=\"badge-dot\" aria-hidden=\"true\"></span>")
            .Append(E(badgeText)).AppendLine("</span>");
        sb.Append("<span class=\"status-item\">Window <strong>").Append(E(FormatWindow(snapshot.WindowMinutes))).AppendLine("</strong></span>");
        sb.Append("<span class=\"status-item\">Bucket <strong>").Append(E(FormatBucket(snapshot.BucketSeconds))).AppendLine("</strong></span>");
        sb.Append("<span class=\"status-item\">Updated <strong>")
            .Append(E(FormatUtcClock(snapshot.GeneratedAtUtc.ToUnixTimeMilliseconds(), withSeconds: true)))
            .AppendLine(" UTC</strong></span>");
        sb.Append("<span class=\"status-item\">Query <strong>")
            .Append(snapshot.QueryDurationMs.ToString("N0", CultureInfo.InvariantCulture))
            .AppendLine(" ms</strong></span>");
        sb.Append("<code class=\"status-path\" title=\"").Append(E(snapshot.DataDirectory)).Append("\">")
            .Append(E(snapshot.DataDirectory)).AppendLine("</code>");
        sb.AppendLine("</div>");
    }

    private static void AppendKpis(StringBuilder sb, DashboardSnapshot snapshot)
    {
        var summary = snapshot.Summary;
        var errors = summary.ClientErrors + summary.ServerErrors;
        var errorRate = summary.Requests > 0
            ? (errors / (double)summary.Requests * 100.0).ToString("0.0", CultureInfo.InvariantCulture) + "%"
            : "—";

        sb.AppendLine("<section class=\"kpis\">");
        AppendKpi(sb, "Requests", summary.Requests.ToString("N0", CultureInfo.InvariantCulture), $"{FormatWindow(snapshot.WindowMinutes)} window");
        AppendKpi(sb, "Non-2xx rate", errorRate, $"{summary.ClientErrors:N0} 4xx · {summary.ServerErrors:N0} 5xx");
        AppendKpi(sb, "Avg HTTP latency", FormatMs(summary.AvgHttpLatencyMs), "http.server.request.duration");
        AppendKpi(sb, "Orders created", summary.OrdersCreated.ToString("N0", CultureInfo.InvariantCulture), "sample.orders.created");
        AppendKpi(sb, "Avg payment", FormatMs(summary.AvgPaymentLatencyMs), "sample.payment.duration");
        AppendKpi(sb, "Overflowed points", snapshot.OverflowPoints.ToString("N0", CultureInfo.InvariantCulture), "is_overflow = true · all time");
        sb.AppendLine("</section>");
    }

    private static void AppendKpi(StringBuilder sb, string label, string value, string sub) =>
        sb.Append("<div class=\"kpi\"><span class=\"kpi-label\">").Append(E(label))
            .Append("</span><strong class=\"kpi-value\">").Append(E(value))
            .Append("</strong><span class=\"kpi-sub\">").Append(E(sub)).AppendLine("</span></div>");

    private static void AppendRequestsCard(StringBuilder sb, DashboardSnapshot snapshot)
    {
        AppendCardStart(
            sb,
            "span-7",
            "Request volume",
            snapshot.HasData
                ? $"{FormatCount(snapshot.Summary.Requests)} requests · {FormatBucket(snapshot.BucketSeconds)} buckets"
                : "no data yet",
            "requests-chart");
        if (snapshot.RequestSeries.Count == 0)
        {
            AppendEmpty(sb, snapshot.HasData ? "No HTTP request metrics in this window yet." : "No metrics written yet. Run the sample with --simulate and wait for the first flush.");
        }
        else
        {
            var label =
                $"Stacked bar chart of HTTP requests by status class over the last {FormatWindow(snapshot.WindowMinutes)}: " +
                $"{FormatCount(snapshot.Summary.Requests)} requests, {FormatCount(snapshot.Summary.ClientErrors)} 4xx, {FormatCount(snapshot.Summary.ServerErrors)} 5xx.";
            sb.Append("<div class=\"chart\" id=\"requests-chart\" role=\"img\" aria-label=\"").Append(E(label)).AppendLine("\"></div>");
        }

        sb.AppendLine("</article>");
    }

    private static void AppendLatencyCard(StringBuilder sb, DashboardSnapshot snapshot)
    {
        AppendCardStart(
            sb,
            "span-7",
            "Latency p95",
            "approx. from explicit histogram buckets",
            "latency-chart");
        if (snapshot.HttpLatencySeries.Count == 0 && snapshot.PaymentLatencySeries.Count == 0)
        {
            AppendEmpty(sb, "No latency histograms in this window yet.");
        }
        else
        {
            var latest = new List<string>();
            if (LatestLatencyValue(snapshot.HttpLatencySeries) is { } http)
            {
                latest.Add("latest HTTP p95 " + FormatMs(http));
            }

            if (LatestLatencyValue(snapshot.PaymentLatencySeries) is { } payment)
            {
                latest.Add("latest payment p95 " + FormatMs(payment));
            }

            var label = $"Line chart of p95 latency over the last {FormatWindow(snapshot.WindowMinutes)}: {string.Join(", ", latest)}.";
            sb.Append("<div class=\"chart\" id=\"latency-chart\" role=\"img\" aria-label=\"").Append(E(label)).AppendLine("\"></div>");
        }

        sb.AppendLine("</article>");
    }

    private static void AppendOrdersCard(StringBuilder sb, DashboardSnapshot snapshot)
    {
        var total = snapshot.OrdersByChannel.Sum(static item => item.Value);
        AppendCardStart(
            sb,
            "span-5",
            "Orders by channel",
            $"{total.ToString("N0", CultureInfo.InvariantCulture)} orders in window",
            "orders-channels");
        if (snapshot.OrdersByChannel.Count == 0)
        {
            AppendEmpty(sb, "No order metrics in this window yet.");
        }
        else
        {
            sb.AppendLine("<div class=\"bars\">");
            foreach (var item in snapshot.OrdersByChannel)
            {
                var share = total > 0 ? item.Value / total * 100.0 : 0;
                AppendBarRow(sb, item.Channel, item.Value, share, "channel-fill");
            }

            sb.AppendLine("</div>");
            if (snapshot.OrdersByStatus.Count > 0)
            {
                sb.AppendLine("<div class=\"chips\">");
                foreach (var status in snapshot.OrdersByStatus)
                {
                    sb.Append("<span class=\"chip ").Append(StatusChipClass(status.Status)).Append("\"><span class=\"chip-dot\" aria-hidden=\"true\"></span>")
                        .Append(E(status.Status)).Append(" <strong>")
                        .Append(FormatCount(status.Value)).AppendLine("</strong></span>");
                }

                sb.AppendLine("</div>");
            }
        }

        sb.AppendLine("</article>");
    }

    private static void AppendDistributionCard(StringBuilder sb, DashboardSnapshot snapshot)
    {
        AppendCardStart(
            sb,
            "span-5",
            "Payment duration distribution",
            "sample.payment.duration · ms buckets",
            "payment-distribution");
        if (snapshot.PaymentDistribution.Count == 0)
        {
            AppendEmpty(sb, "No payment histograms in this window yet.");
        }
        else
        {
            var total = snapshot.PaymentDistribution.Sum(static bucket => bucket.Count);
            var max = snapshot.PaymentDistribution.Max(static bucket => bucket.Count);
            sb.AppendLine("<div class=\"bars bars-distribution\">");
            foreach (var bucket in snapshot.PaymentDistribution)
            {
                var width = max > 0 ? bucket.Count / (double)max * 100.0 : 0;
                var share = total > 0 ? bucket.Count / (double)total * 100.0 : 0;
                AppendBarRow(sb, FormatBucketLabel(bucket), bucket.Count, share, "dist-fill", width);
            }

            sb.AppendLine("</div>");
        }

        sb.AppendLine("</article>");
    }

    private static void AppendActivePaymentsCard(StringBuilder sb, DashboardSnapshot snapshot)
    {
        AppendCardStart(
            sb,
            "span-5",
            "Active payments",
            "sample.payments.active · avg per bucket",
            "active-chart");
        if (snapshot.ActivePaymentsSeries.Count == 0)
        {
            AppendEmpty(sb, "No active-payment gauge samples in this window yet.");
        }
        else
        {
            var latest = snapshot.ActivePaymentsSeries[^1].AvgValue;
            var label =
                $"Line chart of average active payments over the last {FormatWindow(snapshot.WindowMinutes)}; " +
                $"latest bucket average {latest.ToString("0.##", CultureInfo.InvariantCulture)}.";
            sb.Append("<div class=\"chart chart-small\" id=\"active-chart\" role=\"img\" aria-label=\"").Append(E(label)).AppendLine("\"></div>");
        }

        sb.AppendLine("</article>");
    }

    private static void AppendExemplarsCard(StringBuilder sb, DashboardSnapshot snapshot)
    {
        AppendCardStart(
            sb,
            "span-7",
            "Recent exemplars",
            $"{snapshot.Exemplars.Count} latest in window · trace / span IDs",
            "exemplars-table");
        if (snapshot.Exemplars.Count == 0)
        {
            AppendEmpty(sb, "No exemplar rows in this window yet.");
        }
        else
        {
            sb.AppendLine("<div class=\"table-wrap\" tabindex=\"0\" role=\"region\" aria-labelledby=\"exemplars-caption\"><table class=\"data-table\">");
            sb.AppendLine("<caption id=\"exemplars-caption\" class=\"visually-hidden\">Recent exemplars in the selected window</caption>");
            sb.AppendLine("<thead><tr><th scope=\"col\">Time (UTC)</th><th scope=\"col\">Metric</th><th scope=\"col\">Value</th><th scope=\"col\">Trace ID</th><th scope=\"col\">Span ID</th></tr></thead>");
            sb.AppendLine("<tbody>");
            foreach (var row in snapshot.Exemplars)
            {
                var fullTime = FormatUtcTimestamp(row.TsMs);
                var isoTime = DateTimeOffset.FromUnixTimeMilliseconds(row.TsMs).UtcDateTime
                    .ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
                sb.Append("<tr><th scope=\"row\" class=\"mono\"><time datetime=\"").Append(E(isoTime)).Append("\" title=\"")
                    .Append(E(fullTime)).Append("\">")
                    .Append(E(FormatUtcClock(row.TsMs, withSeconds: true))).Append("</time></th><td>")
                    .Append(E(row.MetricName)).Append("</td><td class=\"mono\">")
                    .Append(E(FormatExemplarValue(row.MetricName, row.Value))).Append("</td><td class=\"mono\">")
                    .Append(E(DisplayId(row.TraceId))).Append("</td><td class=\"mono\">")
                    .Append(E(DisplayId(row.SpanId))).AppendLine("</td></tr>");
            }

            sb.AppendLine("</tbody></table></div>");
        }

        sb.AppendLine("</article>");
    }

    private static void AppendDatasetCard(StringBuilder sb, DashboardSnapshot snapshot)
    {
        AppendCardStart(sb, "span-12", "Dataset", "all-time rows and Parquet files on disk", "dataset-stats");
        sb.AppendLine("<div class=\"dataset-stats\">");
        foreach (var table in snapshot.Tables)
        {
            sb.Append("<div class=\"stat-card\"><span class=\"stat-name\">").Append(E(table.Table)).Append("</span><strong class=\"stat-value\">")
                .Append(table.Rows.ToString("N0", CultureInfo.InvariantCulture)).Append(" rows</strong><span class=\"stat-sub\">")
                .Append(table.Files.ToString("N0", CultureInfo.InvariantCulture)).Append(" file(s) · ")
                .Append(E(FormatBytes(table.Bytes))).AppendLine("</span></div>");
        }

        sb.Append("<div class=\"stat-card stat-accent\"><span class=\"stat-name\">cardinality overflow</span><strong class=\"stat-value\">")
            .Append(snapshot.OverflowPoints.ToString("N0", CultureInfo.InvariantCulture))
            .Append(" points</strong><span class=\"stat-sub\">is_overflow = true · all time</span></div>");
        sb.AppendLine("</div>");
        sb.AppendLine("</article>");
    }

    private static void AppendCardStart(StringBuilder sb, string spanClass, string title, string meta, string chartOrContentId)
    {
        sb.Append("<article class=\"card ").Append(spanClass).Append("\" data-content-id=\"").Append(E(chartOrContentId)).AppendLine("\">");
        sb.Append("<header class=\"card-header\"><h2>").Append(E(title)).Append("</h2><span class=\"card-meta\">")
            .Append(E(meta)).AppendLine("</span></header>");
    }

    private static void AppendEmpty(StringBuilder sb, string message) =>
        sb.Append("<div class=\"empty-state\">").Append(E(message)).AppendLine("</div>");

    private static void AppendBarRow(StringBuilder sb, string label, double value, double share, string fillClass, double? widthPercent = null)
    {
        var width = widthPercent ?? share;
        sb.Append("<div class=\"bar-row\"><span class=\"bar-label\" title=\"").Append(E(label)).Append("\">").Append(E(label))
            .Append("</span><div class=\"bar-track\"><div class=\"bar-fill ").Append(fillClass).Append("\" style=\"width:")
            .Append(width.ToString("0.#", CultureInfo.InvariantCulture)).Append("%\"></div></div><span class=\"bar-value\">")
            .Append(value.ToString("N0", CultureInfo.InvariantCulture));
        if (widthPercent is not null)
        {
            sb.Append(" · ").Append(share.ToString("0.#", CultureInfo.InvariantCulture)).Append("%");
        }

        sb.AppendLine("</span></div>");
    }

    private static string StatusChipClass(string status) => status switch
    {
        "accepted" => "chip-green",
        "failed" => "chip-red",
        "rejected" => "chip-amber",
        _ => "chip-neutral",
    };

    private static string FormatBucketLabel(PaymentBucket bucket)
    {
        if (bucket.LowerMs is null && bucket.UpperMs is null)
        {
            return $"bucket {bucket.BucketIndex}";
        }

        if (bucket.LowerMs is null)
        {
            return $"≤ {FormatBound(bucket.UpperMs!.Value)}";
        }

        if (bucket.UpperMs is null)
        {
            return $"> {FormatBound(bucket.LowerMs.Value)}";
        }

        return $"{FormatBound(bucket.LowerMs.Value)}–{FormatBound(bucket.UpperMs.Value)}";
    }

    private static string FormatBound(double value) => value.ToString("0.##", CultureInfo.InvariantCulture);

    private static string FormatWindow(int minutes) => minutes % 60 == 0 ? $"{minutes / 60} h" : $"{minutes} min";

    private static string FormatBucket(int seconds) => seconds >= 60 ? $"{seconds / 60} min" : $"{seconds} s";

    private static string FormatMs(double? milliseconds)
    {
        if (milliseconds is not { } ms)
        {
            return "—";
        }

        if (ms >= 1000)
        {
            return (ms / 1000).ToString("0.00", CultureInfo.InvariantCulture) + " s";
        }

        return ms >= 10
            ? ms.ToString("0.0", CultureInfo.InvariantCulture) + " ms"
            : ms.ToString("0.00", CultureInfo.InvariantCulture) + " ms";
    }

    private static string FormatExemplarValue(string metricName, double value)
    {
        if (string.Equals(metricName, "http.server.request.duration", StringComparison.Ordinal))
        {
            return FormatMs(value * 1000.0);
        }

        return metricName.Contains("duration", StringComparison.Ordinal)
            ? FormatMs(value)
            : value.ToString("0.##", CultureInfo.InvariantCulture);
    }

    private static string FormatAge(double seconds)
    {
        if (seconds < 1)
        {
            return "<1 s";
        }

        if (seconds < 60)
        {
            return seconds.ToString("0", CultureInfo.InvariantCulture) + " s";
        }

        var total = (int)seconds;
        return $"{total / 60} m {total % 60} s";
    }

    private static string FormatBytes(long bytes)
    {
        if (bytes >= 1024 * 1024)
        {
            return (bytes / (1024.0 * 1024.0)).ToString("0.0", CultureInfo.InvariantCulture) + " MB";
        }

        if (bytes >= 1024)
        {
            return (bytes / 1024.0).ToString("0.0", CultureInfo.InvariantCulture) + " KB";
        }

        return bytes.ToString("N0", CultureInfo.InvariantCulture) + " B";
    }

    private static string FormatUtcClock(long epochMs, bool withSeconds)
    {
        var time = DateTimeOffset.FromUnixTimeMilliseconds(epochMs).UtcDateTime;
        var format = withSeconds ? "HH:mm:ss" : "HH:mm";
        return time.ToString(format, CultureInfo.InvariantCulture) + (withSeconds ? " UTC" : string.Empty);
    }

    private static string FormatUtcTimestamp(long epochMs) =>
        DateTimeOffset.FromUnixTimeMilliseconds(epochMs).UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.fff' UTC'", CultureInfo.InvariantCulture);

    private static double? LatestLatencyValue(IReadOnlyList<LatencyPoint> points) =>
        points.Count == 0 ? null : points.MaxBy(static point => point.BucketMs)?.ValueMs;

    private static string DisplayId(string? id) => string.IsNullOrEmpty(id) ? "—" : id;

    private static string FormatCount(long value) => value.ToString("N0", CultureInfo.InvariantCulture);

    private static string FormatCount(double value) => value.ToString("N0", CultureInfo.InvariantCulture);

    private static string E(string value) => WebUtility.HtmlEncode(value);
}
