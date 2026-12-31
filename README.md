# MetricsDuck

A lightweight OpenTelemetry metric exporter for .NET that stages metrics in an embedded, **private in-memory DuckDB** database and flushes immutable, **ZSTD-compressed Parquet** files partitioned by `date=YYYY-MM-DD` (optionally `hour=H`, 0–23).

Because the exporter never opens a shared `.duckdb` file, a separate visualization process can query the Parquet dataset while the web app keeps writing without DuckDB file-lock contention.

- Targets **.NET 10** and **.NET 11** (`net10.0;net11.0`).
- Built on `DuckDB.NET.Data.Full` 2.0.1 and `OpenTelemetry` 1.22.0.
- Uses DuckDB's appender API for staging in one transaction per non-empty batch (no row-by-row `INSERT`), atomic temp-file renames for publication, and background maintenance for compaction and retention.

## How it works

```text
PeriodicExportingMetricReader (e.g. every 10 s)
        │  Export(in Batch<Metric>)
        ▼
Materialize metric points synchronously while the batch is valid
        │
        ▼
DuckDbMetricExporter ──▶ private in-memory DuckDB staging tables (DuckDBAppender, one transaction per batch)
        │                  attributes are staged as parallel VARCHAR[] columns,
        │                  then converted with map(keys, values) during COPY
        │
        ├─ flush when age ≥ 30 s, rows ≥ 100,000, or estimated bytes ≥ 64 MiB
        ├─ ForceFlush / Dispose / shutdown also flush pending rows
        ▼
data/
  otel_metric_points/date=YYYY-MM-DD/[hour=H/]part-*.parquet
  otel_histograms/date=YYYY-MM-DD/[hour=H/]part-*.parquet
  otel_exemplars/date=YYYY-MM-DD/[hour=H/]part-*.parquet
        │
        ▼
ParquetMaintenanceService (out of band)
  - compacts completed small fragments older than 10 min
  - verifies compacted output row counts before retiring sources
  - restores interrupted compactions on the next pass
  - deletes expired partition directories with System.IO
```

Every mutating operation on staging is serialized, so concurrent `Export`, `ForceFlush`, shutdown, and background maintenance calls are thread-safe. Staging is bounded by `MaxStagedRows` and `MaxStagedBytes`; when a flush fails or cannot make room, the incoming batch is rejected with `ExportResult.Failure` instead of growing memory without bound. Rejections record a clear `LastFailure` reason and emit an `ExportBackpressure` event with batch/staged row and byte counts.

## Installation

Install the package with the .NET CLI:

```powershell
dotnet add package MetricsDuck --version 0.3.0
```

Or add a package reference directly:

```xml
<PackageReference Include="MetricsDuck" Version="0.3.0" />
```

The hosting setup example below also requires `OpenTelemetry.Extensions.Hosting`.

## Setup

### ASP.NET Core / generic host (recommended)

`AddDuckDbExporter` registers the exporter together with a `PeriodicExportingMetricReader` configured from the same options object.

```csharp
using MetricsDuck;
using OpenTelemetry;
using OpenTelemetry.Metrics;

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics
        .AddMeter("MyApp")
        .AddDuckDbExporter(options =>
        {
            options.DataDirectory = Path.Combine(builder.Environment.ContentRootPath, "App_Data", "metrics");

            // Reader settings used by the PeriodicExportingMetricReader created by AddDuckDbExporter.
            options.ExportIntervalMilliseconds = 10_000;
            options.ExportTimeoutMilliseconds = 10_000;
            options.TemporalityPreference = MetricReaderTemporalityPreference.Delta;
        }));
```

`AddOpenTelemetry()` comes from the `OpenTelemetry.Extensions.Hosting` package. The sample sets **Delta** temporality because the dashboard SQL below is written for delta rates and distributions; the options default is OpenTelemetry's standard **Cumulative** temporality.

### ASP.NET Core and HttpClient metrics

`MetricsDuck` subscribes to no meters itself. It exports the metrics that the OpenTelemetry `MeterProvider` already collects. To collect ASP.NET Core and `HttpClient` metrics, add their instrumentation inside `.WithMetrics(...)`:

```csharp
using MetricsDuck;
using OpenTelemetry;
using OpenTelemetry.Metrics;

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics
        .AddMeter("MyApp")
        .AddAspNetCoreInstrumentation()
        .AddHttpClientInstrumentation()
        .AddDuckDbExporter(options =>
        {
            options.DataDirectory = Path.Combine(builder.Environment.ContentRootPath, "App_Data", "metrics");
        }));
```

`AddAspNetCoreInstrumentation()` comes from `OpenTelemetry.Instrumentation.AspNetCore`. `AddHttpClientInstrumentation()` comes from `OpenTelemetry.Instrumentation.Http`. Use package versions that match the `OpenTelemetry` package.

Registration on `.WithTracing(...)` does not collect metrics. The `MeterProvider` receives instruments only from registrations on `.WithMetrics(...)` and its views.

On .NET 10 and later, the runtime emits built-in `HttpClient` metrics through the `System.Net.Http` meter. `AddHttpClientInstrumentation()` enables all built-in `HttpClient` metrics by default. To enable them without the instrumentation package, call `.AddMeter("System.Net.Http")` on the metrics builder instead. The emitted metrics are the same.

`builder.Services.AddHttpClient()` registers `IHttpClientFactory` only. It does not connect `HttpClient` to OpenTelemetry.

`MetricsDuck` exports every metric that the `MeterProvider` collects. It has no meter filter of its own.

The OpenTelemetry SDK applies the recommended histogram buckets to `http.client.request.duration` by default since version 1.6.0. Add a view only to change the boundaries, filter tags, or drop the instrument.

### Explicit `PeriodicExportingMetricReader`

If you want to own the reader, construct it yourself. This is equivalent to what `AddDuckDbExporter` does:

```csharp
using MetricsDuck;
using OpenTelemetry;
using OpenTelemetry.Metrics;

var exporter = new DuckDbMetricExporter(new DuckDbMetricExporterOptions
{
    DataDirectory = Path.Combine(builder.Environment.ContentRootPath, "App_Data", "metrics"),
});

var reader = new PeriodicExportingMetricReader(
    exporter,
    exportIntervalMilliseconds: 10_000,
    exportTimeoutMilliseconds: 10_000)
{
    TemporalityPreference = MetricReaderTemporalityPreference.Delta,
};

builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics
        .AddMeter("MyApp")
        .AddReader(reader));
```

The meter provider owns and disposes the reader and exporter. Dispose / shutdown triggers a final collection and flushes pending staged rows to Parquet.

### Resolving the exporter, status, and manual maintenance

When the `MeterProviderBuilder` is backed by an `IServiceCollection` (as with `builder.Services.AddOpenTelemetry()`), `AddDuckDbExporter` also registers the same `DuckDbMetricExporter` instance as a singleton so host code can inject it:

```csharp
using MetricsDuck;
using Microsoft.Extensions.Logging;

public sealed class MetricsMaintenanceService(DuckDbMetricExporter exporter)
{
    public DuckDbMetricExporterStatus GetStatus() => exporter.GetStatus();

    public DuckDbMetricMaintenanceResult RunMaintenance() => exporter.RunMaintenanceOnce();

    public void ReportLastFailure(ILogger logger)
    {
        var status = exporter.GetStatus();
        if (status.LastFailure is { } failure)
        {
            logger.LogWarning(
                "{Operation}/{Context} failed at {OccurredAtUtc}: {ExceptionType}: {ExceptionMessage}",
                failure.Operation,
                failure.Context,
                failure.OccurredAtUtc,
                failure.ExceptionType,
                failure.ExceptionMessage);
        }
    }
}
```

If you configure services directly, the equivalent overload is:

```csharp
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics.AddMeter("MyApp"));

builder.Services.AddDuckDbExporter(options =>
{
    options.DataDirectory = Path.Combine(builder.Environment.ContentRootPath, "App_Data", "metrics");
});
```

`AddDuckDbExporter` on `MeterProviderBuilder` instances created without DI (such as `Sdk.CreateMeterProviderBuilder()`) cannot register services; keep the exporter reference directly in that setup. `RunMaintenanceOnce` is serialized with the background timer and shutdown coordination, works when `EnableBackgroundMaintenance = false`, honors cancellation while queued behind another pass, reports maintenance/cancellation/unexpected errors in `DuckDbMetricMaintenanceResult`, and throws `ObjectDisposedException` once the exporter has been shut down or disposed. `GetStatus()` is a non-blocking snapshot of staged rows/bytes, faulted/finalized state, and the last recorded `DuckDbMetricFailure` (including maintenance failures).

## Options

All defaults live in `DuckDbMetricExporterOptions`.

| Option | Default | Purpose |
| --- | --- | --- |
| `DataDirectory` | *(required)* | Root output directory. Relative paths resolve against the current working directory. Must not contain glob characters (`*`, `?`, `[`, `]`, `{`, `}`), which are rejected at startup because dataset paths are passed to DuckDB `read_parquet` globs during compaction. |
| `ExportIntervalMilliseconds` | `10_000` | Interval used by the `PeriodicExportingMetricReader` created by `AddDuckDbExporter`. |
| `ExportTimeoutMilliseconds` | `10_000` | Export timeout for the created reader. |
| `TemporalityPreference` | `Cumulative` | Temporality preference assigned to the created reader. |
| `MaxExportBatchSize` | `null` | Optional metric-point batch split for the created reader. |
| `FlushAge` | `30 s` | Maximum age of staged rows before an export triggers a Parquet flush. |
| `FlushRowThreshold` | `100,000` | Staged rows that trigger a Parquet flush. |
| `FlushByteThreshold` | `64 MiB` | Estimated staged payload bytes that trigger a flush; `0` disables. |
| `MaxStagedRows` | `500,000` | Hard staging cap. Must be at least `FlushRowThreshold`. |
| `MaxStagedBytes` | `256 MiB` | Hard estimated-byte cap used for backpressure. |
| `PartitionByHour` | `false` | Adds an unpadded `hour=H` (0–23) level below `date=YYYY-MM-DD`. |
| `IncludeExemplars` | `true` | Writes the optional `otel_exemplars` table. |
| `CompactionInterval` | `15 min` | Background compaction/retention interval. |
| `CompactionMinAge` | `10 min` | Minimum fragment age before compaction may rewrite it. |
| `CompactionTargetFileBytes` | `128 MiB` | Target compacted file size; groups are formed greedily. |
| `RetentionPeriod` | `14 days` | Expired UTC date partitions are deleted as whole directories. |
| `EnableBackgroundMaintenance` | `true` | Enables the background timer. Startup recovery/retention still runs when false. |
| `IdleExportWarningWindow` | `null` | How long `Export` may receive only empty batches before a one-time idle warning (event 8 + `MetricsDuck` log warning naming the resolved data directory, stream temporality, and first-batch meter names). `null` derives `max(5 min, 20 × ExportIntervalMilliseconds)`; `TimeSpan.Zero` disables; a non-empty export rearms it. |
| `LoggerFactory` | `null` | Optional `ILoggerFactory` for the `MetricsDuck` log category (failure, backpressure, cleanup, dispose, idle/stuck warnings). In the `AddDuckDbExporter` DI paths a null value auto-resolves the application's `ILoggerFactory` (explicit value wins; filter the `MetricsDuck` category to opt out). With direct construction and no factory set, diagnostics go only to the `MetricsDuck` EventSource. |

Byte figures are deliberately conservative estimates of staged payload size, not exact process RSS.

## Output layout and schema

`DataDirectory` receives one directory per table:

```text
<DataDirectory>/
  .metricsduck.schema.json                       # dataset schema version marker
  .metricsduck.writer.lock                       # exclusive writer lock + owner metadata
  otel_metric_points/
    date=2026-12-17/
      part-20261217T1011121234567Z-3f0c...parquet
      compact-20261217T1100001234567Z-a91b...parquet
  otel_histograms/
    date=2026-12-17/hour=10/part-....parquet     # when PartitionByHour = true
  otel_exemplars/
    date=2026-12-17/part-....parquet             # when IncludeExemplars = true
```

All partition keys are derived from UTC timestamps. Hour partitions use unpadded directory values `hour=0` through `hour=23`, so DuckDB consistently infers the Hive `hour` column as `BIGINT`.

The dataset schema version is recorded in `.metricsduck.schema.json` at the root (`{"schema_version": 1}`). Startup validates the marker, rejects unsupported or invalid versions, and writes it for a new/empty dataset. An unmarked directory that already contains table data is rejected as an unmarked legacy dataset rather than being silently stamped as version 1; migrate/remove that data or create the marker only when it already conforms to the current schema. The table names, column names, and partition column names in this README are the version 1 schema contract and are also exposed as constants on `MetricsDuckSchema` (`MetricsDuckSchema.SchemaVersion`, `Tables`, `Columns`).

A `.metricsduck.writer.lock` file records the active writer's process id, machine name, and UTC start time. The file itself is not the lock: the exporter holds an exclusive OS file handle on it for the writer's lifetime. A second exporter/store opening the same `DataDirectory` fails fast with `IOException` before modifying the dataset or running maintenance. After a crash the OS releases the handle automatically; the remaining lock file is harmless and is overwritten by the next writer, so do not delete it while a writer is running.

### `otel_metric_points`

For `LongSum`, `DoubleSum`, `LongGauge`, `DoubleGauge`, plus OpenTelemetry's non-monotonic sums (`LongSumNonMonotonic`, `DoubleSumNonMonotonic` — stored with their actual `instrument_kind`).

| Column | Type | Notes |
| --- | --- | --- |
| `ts_utc` | `TIMESTAMPTZ NOT NULL` | Metric point end time in UTC. |
| `metric_name` | `VARCHAR NOT NULL` | |
| `metric_unit` | `VARCHAR` | |
| `instrument_kind` | `VARCHAR NOT NULL` | `metric.MetricType.ToString()`. |
| `temporality` | `VARCHAR` | `'Cumulative'`, `'Delta'`, or `NULL`. |
| `value_double` | `DOUBLE NOT NULL` | Long values are widened to double. |
| `attributes` | `MAP(VARCHAR, VARCHAR)` | Normalized measurement tags. |
| `resource_attrs` | `MAP(VARCHAR, VARCHAR)` | Normalized resource attributes. |
| `is_overflow` | `BOOLEAN NOT NULL` | `true` when `otel.metric.overflow = true` is present. |
| `date` | `DATE` | Hive partition column added by `read_parquet(..., hive_partitioning = true)`. |
| `hour` | `BIGINT` | Additional Hive column (`0`–`23`) when `PartitionByHour = true`. |

Cardinality overflow is handled in both forms in `otel_metric_points` and `otel_histograms`: the raw `otel.metric.overflow = 'true'` entry stays in `attributes`, and the typed `is_overflow` column is set so dashboards can exclude or highlight rolled-up points instead of silently treating them as another tag value.

### `otel_histograms`

| Column | Type | Notes |
| --- | --- | --- |
| `ts_utc` | `TIMESTAMPTZ NOT NULL` | |
| `metric_name` | `VARCHAR NOT NULL` | |
| `metric_unit` | `VARCHAR` | |
| `temporality` | `VARCHAR` | |
| `count` | `UBIGINT NOT NULL` | Total observations. |
| `sum_double` | `DOUBLE NOT NULL` | |
| `min_double`, `max_double` | `DOUBLE` | Populated only when `TryGetHistogramMinMaxValues` succeeds; otherwise `NULL`. |
| `explicit_bounds` | `DOUBLE[]` | `N` finite bucket bounds; `NULL` for exponential histograms. |
| `bucket_counts` | `UBIGINT[]` | `N + 1` counts, including the trailing `+Inf` bucket. |
| `exp_scale` | `INTEGER` | Exponential histograms only. |
| `exp_zero_count` | `UBIGINT` | Exponential zero bucket; needed because `count` includes zeros. |
| `pos_offset`, `pos_counts` | `INTEGER`, `UBIGINT[]` | Positive exponential buckets. |
| `neg_offset`, `neg_counts` | `INTEGER`, `UBIGINT[]` | `NULL`: OpenTelemetry .NET 1.22 does not publicly expose negative exponential buckets. |
| `attributes`, `resource_attrs` | `MAP(VARCHAR, VARCHAR)` | |
| `is_overflow` | `BOOLEAN NOT NULL` | `true` when `otel.metric.overflow = true` is present. |

Histogram points with `count == 0` are **not written**. They carry no distribution information and would otherwise add all-zero rows to rate/average/quantile queries.

### `otel_exemplars`

| Column | Type | Notes |
| --- | --- | --- |
| `ts_utc` | `TIMESTAMPTZ NOT NULL` | Exemplar timestamp in UTC. |
| `metric_name` | `VARCHAR NOT NULL` | |
| `value_double` | `DOUBLE NOT NULL` | |
| `trace_id`, `span_id` | `VARCHAR` | Hex strings; `NULL` when no sampled `Activity` was current at measurement time. |
| `filtered_attributes` | `MAP(VARCHAR, VARCHAR)` | Tags dropped by view filtering. |

Missing exemplars (`TryGetExemplars` returning false) are normal and simply produce no exemplar rows.

### Attribute normalization

`MAP(VARCHAR, VARCHAR)` values are normalized consistently while the batch is still valid:

- `string` → unchanged; `null` → `""`.
- `bool` → `"true"` / `"false"`.
- Other `IFormattable` values → invariant-culture string (`200`, `1.5`, ...).
- `IEnumerable` values → `"[a,b,...]"` with elements normalized recursively.
- Duplicate keys keep the last value. Every map is materialized with plain copied arrays/strings; no OpenTelemetry tag enumerators or `MetricPoint` references survive `Export`.

## Querying from a visualization process

Open a read-only DuckDB connection (in-memory or a separate `.duckdb` file) and scan the Parquet glob. DuckDB infers Hive columns such as `date` (`DATE`) and, when enabled, `hour` (`BIGINT`, 0–23):

```sql
SELECT *
FROM read_parquet('C:/metrics/otel_metric_points/**/*.parquet', hive_partitioning = true)
LIMIT 10;
```

Run `SET TimeZone = 'UTC';` on the visualization connection if you want `time_bucket` aligned to UTC (stored timestamps and Hive partitions are UTC). The queries below are exercised by `tests/MetricsDuck.Tests/ReadmeQueryTests.cs`. They assume the Delta temporality configured in the setup example above.

### Time-bucketed rate (Delta counters)

```sql
SELECT time_bucket(INTERVAL '1 minute', ts_utc) AS bucket,
       metric_name,
       SUM(value_double) AS total,
       SUM(value_double) / 60.0 AS per_second
FROM read_parquet('C:/metrics/otel_metric_points/**/*.parquet', hive_partitioning = true)
WHERE metric_name = 'http.server.request.count'
  AND temporality = 'Delta'
GROUP BY ALL
ORDER BY bucket;
```

For **cumulative** counters, take the last snapshot per series per bucket and difference consecutive buckets:

```sql
WITH per_bucket AS (
    SELECT time_bucket(INTERVAL '1 minute', ts_utc) AS bucket,
           attributes['http.route'] AS route,
           max_by(value_double, ts_utc) AS last_value
    FROM read_parquet('C:/metrics/otel_metric_points/**/*.parquet', hive_partitioning = true)
    WHERE metric_name = 'http.server.request.count'
      AND temporality = 'Cumulative'
    GROUP BY ALL
)
SELECT bucket,
       route,
       last_value - LAG(last_value) OVER (PARTITION BY route ORDER BY bucket) AS requests,
       (last_value - LAG(last_value) OVER (PARTITION BY route ORDER BY bucket)) / 60.0 AS per_second
FROM per_bucket
ORDER BY bucket, route;
```

### Time-bucketed averages

Gauge average:

```sql
SELECT time_bucket(INTERVAL '5 minutes', ts_utc) AS bucket,
       metric_name,
       AVG(value_double) AS avg_value,
       COUNT(*) AS samples
FROM read_parquet('C:/metrics/otel_metric_points/**/*.parquet', hive_partitioning = true)
WHERE instrument_kind IN ('LongGauge', 'DoubleGauge')
GROUP BY ALL
ORDER BY bucket;
```

Histogram average (weighted by observation count, Delta temporality):

```sql
SELECT time_bucket(INTERVAL '5 minutes', ts_utc) AS bucket,
       metric_name,
       attributes['http.route'] AS route,
       SUM(sum_double) / NULLIF(SUM(count), 0) AS avg_value,
       SUM(count) AS observations
FROM read_parquet('C:/metrics/otel_histograms/**/*.parquet', hive_partitioning = true)
WHERE metric_name = 'http.server.request.duration'
  AND temporality = 'Delta'
GROUP BY ALL
ORDER BY bucket, route;
```

### Approximate histogram p95 from explicit buckets

This expands `bucket_counts` (including the trailing `+Inf` bucket), accumulates counts, picks the bucket containing the 95th percentile, and interpolates linearly inside a bounded bucket. For an open-ended `+Inf` bucket, `approx_p95` reports its lower bound and `p95_in_open_ended_bucket` is `true`, so you can widen the histogram boundaries or treat it as a lower bound.

```sql
WITH expanded AS (
    SELECT time_bucket(INTERVAL '5 minutes', h.ts_utc) AS bucket,
           h.attributes['http.route'] AS route,
           h.explicit_bounds,
           u.bucket_index - 1 AS bucket_index,   -- convert 1-based ordinality to 0-based bucket index
           u.bucket_count
    FROM read_parquet('C:/metrics/otel_histograms/**/*.parquet', hive_partitioning = true) AS h,
         unnest(h.bucket_counts) WITH ORDINALITY AS u(bucket_count, bucket_index)
    WHERE h.metric_name = 'http.server.request.duration'
      AND h.temporality = 'Delta'
),
counts AS (
    SELECT bucket, route, explicit_bounds, bucket_index, SUM(bucket_count) AS bucket_count
    FROM expanded
    GROUP BY ALL
),
cumulative AS (
    SELECT bucket, route, explicit_bounds, bucket_index, bucket_count,
           SUM(bucket_count) OVER (PARTITION BY bucket, route ORDER BY bucket_index) AS cumulative_count,
           SUM(bucket_count) OVER (PARTITION BY bucket, route) AS total_count
    FROM counts
),
ranked AS (
    SELECT bucket, route, explicit_bounds, bucket_index, bucket_count, total_count,
           cumulative_count,
           cumulative_count - bucket_count AS prev_cumulative,
           CASE WHEN bucket_index = 0 THEN 0.0 ELSE explicit_bounds[bucket_index] END AS lower_bound,
           CASE WHEN bucket_index < len(explicit_bounds) THEN explicit_bounds[bucket_index + 1] ELSE NULL END AS upper_bound,
           ROW_NUMBER() OVER (PARTITION BY bucket, route ORDER BY bucket_index) AS rn
    FROM cumulative
    WHERE total_count > 0
      AND cumulative_count >= 0.95 * total_count
)
SELECT bucket,
       route,
       total_count,
       CASE
           WHEN upper_bound IS NULL THEN lower_bound
           ELSE lower_bound + (upper_bound - lower_bound) * (0.95 * total_count - prev_cumulative) / bucket_count
       END AS approx_p95,
       upper_bound IS NULL AS p95_in_open_ended_bucket
FROM ranked
WHERE rn = 1
ORDER BY bucket, route;
```

For exponential histograms, use `exp_scale` and `pos_counts`/`pos_offset` instead of `explicit_bounds`/`bucket_counts`.

## Compaction, recovery, and retention

- **Compaction:** runs on the background timer (and on the internal `RunOnce` path) for fragments at least `CompactionMinAge` old and smaller than `CompactionTargetFileBytes`. Existing `compact-*.parquet` outputs are not candidates, so each generation of new fragments is compacted once instead of repeatedly rewriting the accumulated partition history. At least two fragments are combined when possible, so a lone fragment is left untouched. Sources are grouped greedily up to the target, with a bound of 128 sources per group.
- **Non-blocking maintenance:** compaction reads, ZSTD rewrites, and row-count verification run outside the file publication gate; only short file-namespace operations (candidate validation, source retirement/publication, retention cleanup, and orphan recovery) hold it. Maintenance passes are serialized, honor shutdown cancellation, and include manual passes in shutdown waits before the writer lock is released; shutdown also interrupts an in-flight DuckDB count/COPY/verification command. Per-operation retention, recovery, and compaction failures are recorded in `GetStatus().LastFailure`, emitted as `MaintenanceFailed`, logged, and returned in `DuckDbMetricMaintenanceResult.Error` for manual passes.
- **Verification:** a compacted file is written to a hidden `.compact-*.parquet.tmp`, fsynced, and read back to verify its row count and schema match the source union (sources with drifted schemas are refused, since `union_by_name` would otherwise merge them silently at equal row counts); only then is it published. Recovery likewise verifies a published compact file is readable and non-empty before discarding retired sources.
- **Crash-safe retirement:** sources are renamed into a hidden `.trash/<id>/*.parquet.retired` directory before the compacted file is renamed to `compact-<id>.parquet`. If the process stops mid-compaction, the next maintenance pass restores retired sources when no published output exists, or deletes retired leftovers when output exists. Readers using `*.parquet` globs never see temp, trash, or retired files.
- **Visibility during compaction:** while a partition is being rewritten there is a brief window where retired sources are hidden before the compacted file is published. Queries see either the old fragments, fewer fragments, or the new compacted file, never duplicates.
- **Retention:** each maintenance pass deletes whole `date=YYYY-MM-DD` directories whose UTC date is older than `now - RetentionPeriod` (the cutoff date itself is kept for the full day). No Parquet rewrites or heavy `DELETE`s are involved.
- **Startup:** retention cleanup and orphan/temp recovery run immediately when the exporter starts, even if the background timer is disabled.

## Operational notes and limits

- **Single writer:** use one exporter/writer process per `DataDirectory`; the exporter enforces this with an exclusive `.metricsduck.writer.lock` OS handle and fails fast with `IOException` on a second writer. Readers can be many and do not need to coordinate with the writer.
- **In-memory staging:** a hard process crash can lose rows staged since the last flush (bounded by `FlushAge`, `FlushRowThreshold`, and `FlushByteThreshold`). Graceful shutdown and `ForceFlush` flush pending rows. Shutdown flushes and closes staging atomically before waiting for background maintenance, so an in-flight export is either included in the final flush or fails instead of being silently discarded. Periodic exports with no new materialized rows still honor `FlushAge` for previously staged rows.
- **Timeout scope:** `ForceFlush(timeout)` and `Shutdown(timeout)` each apply one monotonic deadline per call. `ForceFlush(timeout)` covers waiting for the exporter lifecycle lock, staging lock, and file-publication gate, plus the DuckDB staging-to-Parquet `COPY` of pending rows. `Shutdown(timeout)` covers the same final flush plus canceling background maintenance, interrupting its in-flight DuckDB command, waiting for the maintenance task to stop, and disposal. If the final flush fails before publication (deadline expiry, DuckDB error, or I/O error), the active command is interrupted or the failure is reported, unpublished temp files are removed, staged rows remain intact, and `false` is returned; a failed or timed-out shutdown stops accepting new exports but leaves staging open. Repeated public `Shutdown` calls are no-ops returning `false` per OpenTelemetry `BaseExporter<T>.Shutdown`'s one-shot contract; retry the staged flush with `ForceFlush` while the store is not finalized, and retry/finalize with `Dispose()` (or provider disposal). Once all partition files have been written, the short publish/truncate commit is allowed to finish without cancellation so readers and staging cannot diverge. If rolling back newly published files hits a best-effort delete failure, any final file left visible is kept as committed and its rows are removed from staging so a retry cannot republish them. `Dispose()` has no deadline, and flushes triggered by `Export` itself have no caller-supplied timeout.
- **No shared `.duckdb` file:** a persistent visualizer database can be separate from the Parquet dataset; the exporter's staging DuckDB lives only in memory.
- **Rows are materialized synchronously:** `Export` never keeps `MetricPoint` refs, tag enumerators, or histogram bucket enumerators after returning.
- **Failures:** DuckDB and I/O exceptions are caught in `Export` and returned as `ExportResult.Failure`; already staged rows are retried on the next flush trigger, `ForceFlush`, or the first shutdown attempt. Each non-empty batch is staged in one DuckDB transaction: the appenders are created, filled, and closed inside that transaction, per-partition row/byte deltas are accumulated while appending and merged into staging counters/tallies only after `COMMIT` (O(partitions) metadata instead of a per-row pending list), and any append, close, or commit failure rolls the whole batch back so a failed batch leaves no partial rows, phantom counters, or dirty partitions. If that `ROLLBACK` itself fails, the store becomes faulted with the primary and rollback errors preserved. A failed batch append records the store failure (`StageAndMaybeFlush`/`batch-append-failed`) and emits one store failure event; `Export` records its own failure info and emits `OperationFailed` only when the store did not already emit that exception. A final-flush failure leaves the store open and reports failure so a later `ForceFlush` (while the store is not finalized) or `Dispose()` can retry instead of discarding staging; repeated public `Shutdown` follows OpenTelemetry's one-shot contract and returns `false`. A backpressure rejection records a `backpressure` failure reason and emits `ExportBackpressure` with batch/staged counts. Failures are surfaced through the `MetricsDuck` `EventSource` (see [Diagnostics and failure handling](#diagnostics-and-failure-handling)).
- **Faulted store:** `TruncateStagingLocked` and salvage `DELETE` statements run inside an explicit transaction that is rolled back on failure so the connection stays usable; batch staging transactions likewise roll back on append/close/commit failure. If `ROLLBACK` itself fails (during staging or flushing), or if a salvage cleanup `DELETE` fails after a publish/truncate failure left a committed final visible, the original primary failure remains the primary failure, the cleanup/rollback error is recorded and surfaced, and the store enters an explicit **faulted** state. In that state retained final files stay visible (where applicable), but `Flush`, `TryFlush`, `TryFlushAndDispose`, and `StageAndMaybeFlush` all throw the recorded primary fault exception without staging, publishing, or changing counters, so a retry cannot duplicate committed rows or publish a partial batch. The exporter's `Export` returns `Failure`, `ForceFlush`/`Shutdown` return `false`, and `Dispose` applies the terminal policy below.
- **Not included:** metric descriptions, summary instruments, OTLP protocol support, multi-process writer coordination.

## Diagnostics and failure handling

Failures are recorded as structured `DuckDbMetricFailure` values (operation, context, exception type and message, UTC timestamp) and exposed programmatically through `DuckDbMetricExporter.GetStatus()`. `GetStatus()` returns a non-blocking `DuckDbMetricExporterStatus` with staged rows/bytes, faulted/finalized/flush-succeeded flags, and the latest failure. Manual maintenance is available through `DuckDbMetricExporter.RunMaintenanceOnce(CancellationToken)`, returning a `DuckDbMetricMaintenanceResult`.

The same diagnostics are surfaced through the `System.Diagnostics.Tracing.EventSource` named **`MetricsDuck`** (observable with an in-process `EventListener` or any ETW/EventPipe listener) and through `Microsoft.Extensions.Logging` under the **`MetricsDuck`** logger category: either via an explicitly set `DuckDbMetricExporterOptions.LoggerFactory`, or — in the `AddDuckDbExporter` DI registration paths with `LoggerFactory` left null — via the application's host `ILoggerFactory`, resolved automatically at host startup / meter-provider build / exporter resolution (an explicit factory always wins; filter the `MetricsDuck` category to opt out). With direct construction and no factory set, only the EventSource channel fires. Both channels cover flush failures, timeouts, cleanup/faulted-store failures, backpressure, operation failures, failed disposal, maintenance failures, idle-export warnings, and stuck-staging warnings. The exporter also logs its effective configuration once at startup (`Information`, e.g. resolved absolute `DataDirectory`, temporality, flush thresholds/caps, retention, background maintenance), replayed on first logger fill in DI paths.

The `MetricsDuck` EventSource also publishes EventCounters (visible with `dotnet-counters monitor --counters MetricsDuck` or any EventPipe consumer; classic in-process `EventListener` does not receive counter payloads): `exports_total`, `rejected_batches_total`, `rejected_rows_total`, `flush_failures_total`, `overflow_rows_total` (rows in successfully staged batches carrying `is_overflow`), and polling gauges `staged_rows` / `staged_bytes` (refreshed on export/flush completion and `GetStatus()`).

| Event ID | Name | Level | Payload fields |
| --- | --- | --- | --- |
| 1 | `FlushFailed` | Error | `operation`, `context`, `exceptionType`, `exceptionMessage`, `stagedRows`, `stagedBytes`, `storeFaulted` |
| 2 | `FlushTimedOut` | Warning | `operation`, `context`, `exceptionType`, `exceptionMessage`, `stagedRows`, `stagedBytes` |
| 3 | `CleanupFailed` | Error | `operation`, `primaryExceptionType`, `primaryExceptionMessage`, `cleanupExceptionType`, `cleanupExceptionMessage`, `retainedPartitions`, `stagedRows`, `stagedBytes` |
| 4 | `OperationFailed` | Error | `operation`, `context`, `exceptionType`, `exceptionMessage`, `stagedRows`, `stagedBytes`, `storeFinalized` |
| 5 | `DisposeFailed` | Error | `exceptionType`, `exceptionMessage`, `stagedRows`, `stagedBytes`, `storeFaulted`, `storeReleased`, `releaseExceptionType`, `releaseExceptionMessage` |
| 6 | `ExportBackpressure` | Warning | `operation`, `context`, `reason`, `batchRows`, `batchBytes`, `stagedRows`, `stagedBytes` |
| 7 | `MaintenanceFailed` | Error | `operation`, `context`, `exceptionType`, `exceptionMessage` |
| 8 | `ExporterIdle` | Warning | `dataDirectory`, `temporality`, `meterCount`, `meterNames`, `idleMilliseconds` |
| 9 | `StagingStuck` | Warning | `dataDirectory`, `stagedRows`, `stagedBytes`, `stagedAgeMilliseconds`, `thresholdMilliseconds` |

Failure behavior and terminal policy:

- **Export failures and backpressure:** a materialization, staging, or flush exception in `Export`
  returns `ExportResult.Failure` and records operation `Export`/context `stage-or-flush-failed`.
  It emits `OperationFailed` unless the store already recorded and emitted the same exception (for
  example a failed batch append emits one store `FlushFailed` event and a `CleanupFailed` event on
  rollback failure). A failed batch append rolls staging back and records a store `LastFailure`
  (`StageAndMaybeFlush`/`batch-append-failed`) before rethrowing. A capacity rejection returns
  `ExportResult.Failure` and records operation `Export`/context `backpressure` with a clear reason;
  it emits `ExportBackpressure` with the reason plus batch/staged row and byte counts. Repeated
  backpressure events are not throttled (the reader/export cadence bounds them).
- **Final flush failure outside `Dispose`:** `TryFlush`/`TryFlushAndDispose` capture the original
  timeout or DuckDB/I/O exception (operation and context) in `FlushTimedOut`/`FlushFailed`; staged
  rows remain intact and `TryFlushAndDispose` returns `false` with `completed = false`, leaving the
  store open so a later `ForceFlush` (while the store is not finalized) or `Dispose()` can retry;
  repeated public `Shutdown` is a no-op returning `false` per OpenTelemetry's one-shot
  `BaseExporter<T>.Shutdown` contract. Exporter lifecycle failures
  also emit `OperationFailed` with the exporter operation (`ForceFlush`, `Shutdown`, or `Dispose`);
  the event's staged counters are read through non-blocking snapshots so a lifecycle-lock timeout
  never waits for a store gate held by another thread.
- **`Dispose` terminal policy:** `Dispose()` runs one infinite-deadline finalization attempt. If that
  final flush still fails (disk full, I/O error, or a faulted store), the failure is recorded and
  surfaced via `OperationFailed` and `DisposeFailed`, background maintenance is stopped, and the
  store/connection is released (disposed) instead of being left silently stranded. Because `Dispose`
  cannot be retried, unflushed staged rows are explicitly abandoned after the failure is recorded;
  `DisposeFailed` reports the abandoned `stagedRows`/`stagedBytes` and `storeReleased = true` (with
  any release exception in `releaseExceptionType`/`releaseExceptionMessage`). The store is marked
  finalized with the final flush failed so subsequent flush/shutdown calls report failure.
  Under the lifecycle lock the policy first re-checks finalization: if another thread already
  finalized successfully (`storeFinalized && finalFlushSucceeded`), it returns without changing
  flags, closing/disposing the store again, or emitting `DisposeFailed`. It closes staging
  acceptance and snapshots counts atomically; if no staged rows remain and the store is not faulted
  after that close (for example a concurrent `ForceFlush` published all remaining rows after this
  thread's failed attempt), finalization is treated as successful (`storeFinalized = true`,
  `finalFlushSucceeded = true`) and resources are released without emitting `DisposeFailed` unless
  the release itself fails (reported with zero abandoned rows). Otherwise the staged rows are
  abandoned and `DisposeFailed` is emitted as described above.
- **Salvage cleanup failure:** if rollback deletion leaves a final file visible and the salvage
  `DELETE` cleanup fails, the original publish/truncate failure is rethrown as the primary error,
  `CleanupFailed` reports both the primary and cleanup exceptions plus the retained partition/row
  counts, and the store becomes faulted as described above. `TryFlushAndDispose` on an already
  faulted store throws the recorded primary exception without flushing or disposing (`completed`
  stays `false`); the exporter turns that into `false` for shutdown and releases the store through
  the `Dispose` terminal policy.

## Analyzers

The repo uses the .NET SDK's built-in NetAnalyzers plus these development-only (`PrivateAssets="all"`) analyzer packages in `Directory.Build.props`:

- `Microsoft.CodeAnalysis.BannedApiAnalyzers` `5.6.0` — enforces `BannedSymbols.txt`, which bans local-time and ambient-culture APIs so persisted timestamps, partition keys, and SQL literals stay UTC and invariant.
- `Microsoft.CodeAnalysis.PublicApiAnalyzers` `5.6.0` — library project only; tracks the public surface in `src/MetricsDuck/PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt`. Any public API change must update those files.
- `IDisposableAnalyzers` `4.0.8` — ownership and disposal rules (`IDISP001`–`IDISP017`) across library and tests.
- `Meziantou.Analyzer` `3.0.357` — broad correctness, async, performance, and security rules. Its style-only `MA0008`, `MA0048`, and `MA0051` rules are disabled in `.editorconfig`; narrow ownership-transfer and intentional-disposal exceptions use local pragmas with justifications.

`Microsoft.CodeAnalysis.NetAnalyzers` and `Microsoft.VisualStudio.Threading.Analyzers` are intentionally not referenced: the SDK already supplies NetAnalyzers, and the Visual Studio threading rules target JTF/UI-thread code rather than this library.

## Sample application

`samples/MetricsDuck.Sample` is a small ASP.NET Core order service that exports through `AddDuckDbExporter` using Delta temporality. It defines an order counter, an in-flight up/down counter, an explicit-bucket payment-duration histogram, an observable gauge, and a deliberately high-cardinality `sample.catalog.views` counter (cardinality limit 5) so the output demonstrates `is_overflow` rows. The `order.channel` tag is normalized to `web`, `mobile`, `partner`, or `other` (missing values default to `web`), and `sample.orders.created` carries a defensive cardinality limit of 24 so request bodies cannot create unbounded tag values or series. OpenTelemetry .NET exemplars are enabled with `TraceBased` filtering, so exemplar rows carry real trace and span ids from the ASP.NET Core request Activity. Reader settings are shortened for demos: export every 2 s and flush staged rows at 5 s.

```powershell
# Terminal 1: producer + built-in traffic simulator (writes App_Data/metrics under the current directory)
dotnet run --project samples/MetricsDuck.Sample -- --simulate

# Terminal 2: inspect the Parquet dataset with its own read-only DuckDB connection
dotnet run --project samples/MetricsDuck.Sample -- --dump
```

Without `--simulate`, the service still records real ASP.NET Core and custom metrics when you call its endpoints:

```text
GET  /health
GET  /orders/{id}
POST /orders          {"channel":"web","itemId":42,"amount":19.95}
```

Options:

- `--simulate` registers a hosted service that sends a mix of valid, rejected, and slow requests to the service itself, so all tables fill without an external load generator.
- `--data-dir <path>` overrides the output directory for both the service and `--dump` (default: `App_Data/metrics` under the current directory).
- `--dump` opens an in-memory DuckDB connection, scans `read_parquet(..., hive_partitioning = true)` for `otel_metric_points`, `otel_histograms`, and `otel_exemplars`, and prints columns, file/row counts, rows by `metric_name`, sample rows, overflow-point count, and exemplar rows with `trace_id`. It works while the producer is running.

The sample also serves a local dashboard at `/dashboard` (for example `http://localhost:5000/dashboard` when started with the default URLs):

- **htmx 4.0.2** polls `/dashboard/fragment` every 5 s with the selected window (`15 minutes`, `1 hour`, `6 hours`, `24 hours`) and swaps server-rendered HTML for the status badge, KPI tiles, channel/status bars, payment-duration distribution, exemplar table, and dataset stats.
- **Apache ECharts 6.1.0** renders the interactive request-volume (stacked by status class), latency p95 (HTTP and payment), and active-payments charts from JSON embedded in the htmx fragment, following the system light/dark color scheme.
- Accessibility: the page opts into OS text scaling (`text-scale`), uses `light-dark()` tokens, focus-visible outlines, a skip link, semantic table markup with a scrollable region and a stacked layout under narrow container widths, chart `role="img"` descriptions, and forced-colors fallbacks.
- Each request reads the Parquet files through a fresh in-memory DuckDB connection (read-only, no shared `.duckdb` file), so the dashboard keeps working while the producer and compaction are running. Both libraries are vendored under `samples/MetricsDuck.Sample/wwwroot/vendor/` with their license files so the sample stays offline and has no npm build step.
- Static assets are served with `MapStaticAssets()`; `StaticWebAssetsLoader` enables the build manifest outside Development so running the built executable or `dotnet run` both serve the dashboard.

`/api/dashboard?minutes=15` returns the same snapshot as JSON for scripting or tests.

The sample targets `net11.0`; the library itself targets `net10.0` and `net11.0`.

## Build and test

```powershell
dotnet build MetricsDuck.slnx
dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -f net11.0
dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -f net10.0
```

A summary of the model-checking and systematic concurrency validation performed during development is in [`docs/design-verification.md`](docs/design-verification.md).

For the release-mode profiling harness and the recorded stage-split baseline, see [`docs/performance-baseline.md`](docs/performance-baseline.md); for all experiment outcomes and open decisions, see [`docs/performance-experiments-summary.md`](docs/performance-experiments-summary.md).

The test suite exercises scalar/counter/gauge export and schema creation, explicit histograms with `N+1` buckets and optional min/max, exponential histograms, exemplars and cardinality overflow, age/row/byte flush triggers (including empty-batch age flushes), concurrent `Export` + `ForceFlush`, atomic flush/dispose under concurrent staging, bounded flush/dispose timeouts that do not wait on store-gate diagnostics, publish rollback salvage, truncate-failure rollback, transactional batch close/creation failure rollback and rollback-failure faulting, salvage cleanup-failure faulting/no-republish, final-flush failure diagnostics and `Dispose` terminal policy including late-policy races with successful finalization or `ForceFlush` recovery, export failure/backpressure event diagnostics, public status snapshots and maintenance results, `ILogger` diagnostics, DI registration/resolution, per-partition batch-delta merging and first-staged-at preservation, dataset schema marker validation and stable hour partition typing, exclusive single-writer lock acquisition/release/fail-fast behavior, cross-connection `read_parquet(..., hive_partitioning = true)` queries, compaction, interrupted-compaction recovery, non-recompaction of compacted outputs, maintenance cancellation, background maintenance, retention cleanup, and the README SQL queries.

## License

MIT — see [LICENSE](LICENSE).
