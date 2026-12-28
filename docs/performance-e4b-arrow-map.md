# E4b: direct-MAP Arrow staging prototype

Date: 2026-12-23. Same environment as E0/E4a: Windows 10.0.26300, .NET 11.0.1, 16 logical processors, workstation GC. Raw runs are under `artifacts/perf/e4b/`.

## Question

E4a isolated the COPY cost to the per-row `map(attribute_keys, attribute_values)` conversion (synthetic probe: 3.35 s → 0.75 s with pre-materialized MAP columns). E4b prototypes staging attributes/resources as `MAP(VARCHAR, VARCHAR)` directly through `DuckDBArrowAppender`, keeping the array staging path as the production default.

The prototype is behind the internal `UseArrowMapStaging` option and the `arrow-map` harness arm. Production defaults, public API, Parquet schema, and ZSTD codec are unchanged. Arrow staging inserts into the same final column layout, and `BuildPartitionSelect` simply selects `attributes` / `resource_attrs` instead of calling `map(...)`.

## Paired results

Three alternating cycles per workload, separate process per run, paired `default` vs `arrow-map`.

### W2 (8k counter + 2k histogram rows per export, 20 exports, 100k-row flush threshold)

| Metric | default median (range) | arrow-map median (range) | Delta |
|---|---:|---:|---:|
| Export total | 19,688 ms (17,685–19,915) | 19,878 ms (19,827–20,611) | **+1.0%** |
| COPY total | 15,152 ms (13,054–15,469) | 2,298 ms (2,161–2,354) | **−84.8%** (6.6× faster) |
| Append total | 3,962 ms | 17,378 ms | **+339%** |
| `ProviderForceFlush` p95 | 7,786 ms | 1,945 ms | −75% |
| File bytes | 171,694 | 171,681 | ~same |
| Allocated bytes | 116.3 MB | 429.6 MB | **+270%** |
| Process CPU | 22,641 ms | 24,531 ms | **+8.3%** |

### W3 (20k counter + 5k histogram rows/export, 8 exports, `AlwaysOn` exemplars, hourly partitions)

| Metric | default median (range) | arrow-map median (range) | Delta |
|---|---:|---:|---:|
| Export total | 20,926 ms (20,846–20,926) | 20,585 ms (20,360–20,732) | **−1.6%** |
| COPY total | 15,631 ms (15,471–15,709) | 2,583 ms (2,443–2,593) | **−83.5%** (6.1× faster) |
| Append total | 4,074 ms | 17,001 ms | **+317%** |
| `ProviderForceFlush` p95 | 4,732 ms | 3,096 ms | −35% |
| File bytes | 614,577 | 611,551 | −0.5% |
| Allocated bytes | 185.8 MB | 560.9 MB | **+202%** |
| Process CPU | 25,516 ms | 26,094 ms | +2.3% |

All runs had exact point/histogram/exemplar row counts and zero MetricsDuck failure events. `arrow-map` W3 row output included the same 160k points + 40k histograms + 200k exemplars as default.

## Correctness checks

- W2 schema compare of `otel_metric_points` and `otel_histograms` against default: **SCHEMA MATCH** (`artifacts/perf/e4b/schema-compare-w2.txt`).
- W1 points schema compare: **SCHEMA MATCH** (`artifacts/perf/e4b/schema-compare.txt`).
- Reader aggregate query (`GROUP BY metric_name`) succeeded for every default and arrow-map run; row counts matched exact expectations.
- No default-path tests changed behavior: `dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -f net11.0 -c Release` passed after the prototype, 72 passed / 0 failed (one unrelated maintenance-coordination test flaked once and passed in isolation and in the full rerun).

## Reading

- **COPY goal achieved:** direct MAP staging cuts COPY time ~6× and removes the `map()` conversion almost entirely.
- **Net export goal missed:** Arrow record-batch construction and `AppendBatch` move roughly 13 s into append (append rows ~57–65 µs/row), offsetting the COPY savings. Total export time is neutral on W2 (+1.0%) and within noise on W3 (−1.6%), below the ≥10% adoption gate.
- **Resource regression:** Arrow staging allocates ~3× more managed memory and causes more Gen2 GC; CPU is equal or higher. `ProviderForceFlush` p95 improves because the expensive copy is no longer inside the flush-triggering export, but total work is not lower.
- **Conclusion:** the schema-compatible direct-MAP idea is viable, but the Arrow batch-building path is too expensive as implemented. Do not adopt yet. E4c subsequently profiled the append split and found native Arrow-to-MAP `AppendBatch` is 72% of append; see [`performance-e4c-arrow-ingestion.md`](performance-e4c-arrow-ingestion.md).

## Status

Prototype only; no defaults promoted. Add `arrow-map` as an experiment arm; keep `UseArrowMapStaging` internal.
