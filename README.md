# MetricsDuck

A lightweight OpenTelemetry metric exporter for .NET that stages metrics in an embedded, **private in-memory DuckDB** database and flushes immutable, **ZSTD-compressed Parquet** files partitioned by `date=YYYY-MM-DD` (optionally `hour=HH`).

Because the exporter never opens a shared `.duckdb` file, a separate visualization process can query the Parquet dataset while the web app keeps writing without DuckDB file-lock contention.

- Targets **.NET 10** and **.NET 11** (`net10.0;net11.0`).
- Built on `DuckDB.NET.Data.Full` 2.0.1 and `OpenTelemetry` 1.22.0.
- Uses DuckDB's appender API for staging (no row-by-row `INSERT`), atomic temp-file renames for publication, and background maintenance for compaction and retention.

## How it works

```text
PeriodicExportingMetricReader (e.g. every 10 s)
        │  Export(in Batch<Metric>)
        ▼
Materialize metric points synchronously while the batch is valid
        │
        ▼
DuckDbMetricExporter ──▶ private in-memory DuckDB staging tables (DuckDBAppender)
        │                  attributes are staged as parallel VARCHAR[] columns,
        │                  then converted with map(keys, values) during COPY
        │
        ├─ flush when age ≥ 30 s, rows ≥ 100,000, or estimated bytes ≥ 64 MiB
        ├─ ForceFlush / Dispose / shutdown also flush pending rows
        ▼
data/
  otel_metric_points/date=YYYY-MM-DD/[hour=HH/]part-*.parquet
  otel_histograms/date=YYYY-MM-DD/[hour=HH/]part-*.parquet
  otel_exemplars/date=YYYY-MM-DD/[hour=HH/]part-*.parquet
        │
        ▼
ParquetMaintenanceService (out of band)
  - compacts completed small fragments older than 10 min
  - verifies compacted output row counts before retiring sources
  - restores interrupted compactions on the next pass
  - deletes expired partition directories with System.IO
```

Every mutating operation on staging is serialized, so concurrent `Export`, `ForceFlush`, shutdown, and background maintenance calls are thread-safe. Staging is bounded by `MaxStagedRows` and `MaxStagedBytes`; when a flush fails or cannot make room, the incoming batch is rejected with `ExportResult.Failure` instead of growing memory without bound.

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

## Options

All defaults live in `DuckDbMetricExporterOptions`.

| Option | Default | Purpose |
| --- | --- | --- |
| `DataDirectory` | *(required)* | Root output directory. Relative paths resolve against the current working directory. |
| `ExportIntervalMilliseconds` | `10_000` | Interval used by the `PeriodicExportingMetricReader` created by `AddDuckDbExporter`. |
| `ExportTimeoutMilliseconds` | `10_000` | Export timeout for the created reader. |
| `TemporalityPreference` | `Cumulative` | Temporality preference assigned to the created reader. |
| `MaxExportBatchSize` | `null` | Optional metric-point batch split for the created reader. |
| `FlushAge` | `30 s` | Maximum age of staged rows before an export triggers a Parquet flush. |
| `FlushRowThreshold` | `100,000` | Staged rows that trigger a Parquet flush. |
| `FlushByteThreshold` | `64 MiB` | Estimated staged payload bytes that trigger a flush; `0` disables. |
| `MaxStagedRows` | `500,000` | Hard staging cap. Must be at least `FlushRowThreshold`. |
| `MaxStagedBytes` | `256 MiB` | Hard estimated-byte cap used for backpressure. |
| `PartitionByHour` | `false` | Adds an `hour=HH` level below `date=YYYY-MM-DD`. |
| `IncludeExemplars` | `true` | Writes the optional `otel_exemplars` table. |
| `CompactionInterval` | `15 min` | Background compaction/retention interval. |
| `CompactionMinAge` | `10 min` | Minimum fragment age before compaction may rewrite it. |
| `CompactionTargetFileBytes` | `128 MiB` | Target compacted file size; groups are formed greedily. |
| `RetentionPeriod` | `14 days` | Expired UTC date partitions are deleted as whole directories. |
| `EnableBackgroundMaintenance` | `true` | Enables the background timer. Startup recovery/retention still runs when false. |

Byte figures are deliberately conservative estimates of staged payload size, not exact process RSS.

## Output layout and schema

`DataDirectory` receives one directory per table:

```text
<DataDirectory>/
  otel_metric_points/
    date=2026-12-17/
      part-20261217T1011121234567Z-3f0c...parquet
      compact-20261217T1100001234567Z-a91b...parquet
  otel_histograms/
    date=2026-12-17/hour=10/part-....parquet     # when PartitionByHour = true
  otel_exemplars/
    date=2026-12-17/part-....parquet             # when IncludeExemplars = true
```

All partition keys are derived from UTC timestamps.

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
| `hour` | `VARCHAR` | Additional Hive column (`'00'`–`'23'`) when `PartitionByHour = true`. |

Cardinality overflow is handled in both forms: the raw `otel.metric.overflow = 'true'` entry stays in `attributes`, and the typed `is_overflow` column is set so dashboards can exclude or highlight rolled-up points instead of silently treating them as another tag value.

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

Open a read-only DuckDB connection (in-memory or a separate `.duckdb` file) and scan the Parquet glob. DuckDB infers Hive columns such as `date` and `hour`:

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
- **Non-blocking maintenance:** compaction reads, ZSTD rewrites, and row-count verification run outside the file publication gate; only short file-namespace operations (candidate validation, source retirement/publication, retention cleanup, and orphan recovery) hold it. Maintenance passes are serialized and check cancellation between groups.
- **Verification:** a compacted file is written to a hidden `.compact-*.parquet.tmp`, read back to verify its row count matches the source union, and only then published.
- **Crash-safe retirement:** sources are renamed into a hidden `.trash/<id>/*.parquet.retired` directory before the compacted file is renamed to `compact-<id>.parquet`. If the process stops mid-compaction, the next maintenance pass restores retired sources when no published output exists, or deletes retired leftovers when output exists. Readers using `*.parquet` globs never see temp, trash, or retired files.
- **Visibility during compaction:** while a partition is being rewritten there is a brief window where retired sources are hidden before the compacted file is published. Queries see either the old fragments, fewer fragments, or the new compacted file, never duplicates.
- **Retention:** each maintenance pass deletes whole `date=YYYY-MM-DD` directories whose UTC date is older than `now - RetentionPeriod` (the cutoff date itself is kept for the full day). No Parquet rewrites or heavy `DELETE`s are involved.
- **Startup:** retention cleanup and orphan/temp recovery run immediately when the exporter starts, even if the background timer is disabled.

## Operational notes and limits

- **Single writer:** use one exporter/writer process per `DataDirectory`. Readers can be many and do not need to coordinate with the writer.
- **In-memory staging:** a hard process crash can lose rows staged since the last flush (bounded by `FlushAge`, `FlushRowThreshold`, and `FlushByteThreshold`). Graceful shutdown and `ForceFlush` flush pending rows. `ForceFlush` and shutdown honor their timeout while waiting on lifecycle/staging locks (an already-running DuckDB write is not preempted), and shutdown flushes and closes staging atomically before waiting for background maintenance, so an in-flight export is either included in the final flush or fails instead of being silently discarded. Periodic exports with no new materialized rows still honor `FlushAge` for previously staged rows.
- **No shared `.duckdb` file:** a persistent visualizer database can be separate from the Parquet dataset; the exporter's staging DuckDB lives only in memory.
- **Rows are materialized synchronously:** `Export` never keeps `MetricPoint` refs, tag enumerators, or histogram bucket enumerators after returning.
- **Failures:** DuckDB and I/O exceptions are caught in `Export` and returned as `ExportResult.Failure`; already staged rows are retried on the next flush trigger, `ForceFlush`, or shutdown.
- **Not included:** metric descriptions, summary instruments, OTLP protocol support, multi-process writer coordination.

## Analyzers

The repo uses the .NET SDK's built-in NetAnalyzers plus these development-only (`PrivateAssets="all"`) analyzer packages in `Directory.Build.props`:

- `Microsoft.CodeAnalysis.BannedApiAnalyzers` `5.6.0` — enforces `BannedSymbols.txt`, which bans local-time and ambient-culture APIs so persisted timestamps, partition keys, and SQL literals stay UTC and invariant.
- `Microsoft.CodeAnalysis.PublicApiAnalyzers` `5.6.0` — library project only; tracks the public surface in `src/MetricsDuck/PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt`. Any public API change must update those files.
- `IDisposableAnalyzers` `4.0.8` — ownership and disposal rules (`IDISP001`–`IDISP017`) across library and tests.
- `Meziantou.Analyzer` `3.0.357` — broad correctness, async, performance, and security rules. Its style-only `MA0008`, `MA0048`, and `MA0051` rules are disabled in `.editorconfig`; narrow ownership-transfer and intentional-disposal exceptions use local pragmas with justifications.

`Microsoft.CodeAnalysis.NetAnalyzers` and `Microsoft.VisualStudio.Threading.Analyzers` are intentionally not referenced: the SDK already supplies NetAnalyzers, and the Visual Studio threading rules target JTF/UI-thread code rather than this library.

## Build and test

```powershell
dotnet build MetricsDuck.slnx
dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -f net11.0
dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -f net10.0
```

The test suite exercises scalar/counter/gauge export and schema creation, explicit histograms with `N+1` buckets and optional min/max, exponential histograms, exemplars and cardinality overflow, age/row/byte flush triggers (including empty-batch age flushes), concurrent `Export` + `ForceFlush`, atomic flush/dispose under concurrent staging, bounded flush/dispose timeouts, cross-connection `read_parquet(..., hive_partitioning = true)` queries, backpressure, compaction, interrupted-compaction recovery, non-recompaction of compacted outputs, maintenance cancellation, background maintenance, retention cleanup, and the README SQL queries.
