# Performance baseline: export stage split (E0)

Generated 2026-12-23 on Windows 10.0.26300, .NET 11.0.1, 16 logical processors, workstation GC (`serverGc=false`). Raw reports: `artifacts/perf/baseline-w1.json`, `baseline-w2.json`, `baseline-w3.json`.

This is a single recorded run per scenario after a tiny warm-up and does not make an A/B optimization claim. The baseline exists to name the limiter before changing thresholds or concurrency.

## Harness

`tests/MetricsDuck.Perf` is a release-mode console harness added with `MetricsDuckProfiler` hooks in the exporter/store. Hooks are disabled when no sink is attached.

```powershell
dotnet run -c Release --project tests/MetricsDuck.Perf -- --scenario w1 --output artifacts/perf/baseline-w1.json
dotnet run -c Release --project tests/MetricsDuck.Perf -- --scenario w2 --output artifacts/perf/baseline-w2.json
dotnet run -c Release --project tests/MetricsDuck.Perf -- --scenario w3 --output artifacts/perf/baseline-w3.json
```

Workloads record real OpenTelemetry instruments and call `MeterProvider.ForceFlush()` per iteration instead of waiting for the reader's wall-clock interval. Delta temporality is used, byte-triggered flushing is disabled (`FlushByteThreshold=0`), and background maintenance is disabled. Each scenario runs in its own process and fails on any MetricsDuck warning/error event or row-count mismatch.

| Scenario | Shape | Threshold |
|---|---|---|
| W1 | 20 counter instruments × 10 series = 200 points/export, 30 exports, 5 tags | 1,000 rows → 6 flushes |
| W2 | 8k counter series + 2k histogram series/export, 20 exports, 8 tags | 100,000 rows → 2 flushes |
| W3 | 20k counter series + 5k histogram series/export, 8 exports, 8 tags, `ExemplarFilterType.AlwaysOn`, hourly partitions | 100,000 rows → 4 flushes |
| W3-partition-fanout | Direct store batch of 90k points across 2 UTC dates and 3 hourly partitions | 90,000 rows → 3 files |

W3's real exporter path writes 200,000 exemplar rows in addition to 160,000 points and 40,000 histograms because `AlwaysOn` makes every histogram measurement eligible; the supplemental fanout scenario isolates partition/file count from OTel collection.

## Results

Stage shares are inclusive totals (nested timers are not additive). `COPY` is inside `Flush`, which is inside `StageAndMaybeFlush`, which is inside `ExportTotal`.

| Stage | W1 | W2 | W3 |
|---|---:|---:|---:|
| Total `ExportTotal` | 1,184.6 ms | 20,146.4 ms | 22,283.5 ms |
| `Materialize` | 24.2 ms (2.0%) | 479.8 ms (2.4%) | 1,306.7 ms (5.9%) |
| `StageAndMaybeFlush` | 1,155.4 ms (97.5%) | 19,661.9 ms (97.6%) | 20,971.8 ms (94.1%) |
| `StoreGateWait` | 0.017 ms | 0.048 ms | 0.018 ms |
| `StoreGateHeld` | 1,154.0 ms | 19,660.8 ms | 20,970.7 ms |
| `AppendTotal` | 566.0 ms (47.8%) | 4,613.9 ms (22.9%) | 4,655.3 ms (20.9%) |
| — appender open | 27.7 ms | 23.2 ms | 10.4 ms |
| — rows | 213.5 ms | 1,807.9 ms | 2,065.4 ms |
| — appender close | 189.0 ms | 1,802.7 ms | 1,643.0 ms |
| — commit | 88.8 ms | 935.6 ms | 912.0 ms |
| `FlushTotal` | 587.8 ms (49.6%) | 15,046.5 ms (74.7%) | 16,315.1 ms (73.2%) |
| — `FlushCopyPartition` | 508.2 ms (42.9%) | 14,951.4 ms (74.2%) | 16,194.1 ms (72.7%) |
| — `FlushPublishTruncate` | 79.2 ms (6.7%) | 95.0 ms (0.5%) | 120.2 ms (0.5%) |

End-to-end and correctness counters:

| Metric | W1 | W2 | W3 |
|---|---:|---:|---:|
| `ProviderForceFlush` p50 / p95 | 21.3 / 123.8 ms | 223.5 / 7,586.1 ms | 2,805.2 / 5,101.9 ms |
| Persisted rows | 6,000 points | 160k points + 40k histograms | 160k points + 40k histograms + 200k exemplars |
| Row count / failure check | PASS / 0 | PASS / 0 | PASS / 0 |
| Parquet files / bytes | 6 / 26 KB | 4 / 172 KB | 12 / 614 KB |
| Reader query median (fresh in-memory connection) | 114.3 ms | 98.1 ms | 115.0 ms |
| Process CPU / allocated / GC gen0-1-2 | 3,250 ms / 6.8 MB / 0-0-0 | 23,609 ms / 116.3 MB / 13-9-1 | 27,781 ms / 185.8 MB / 22-16-4 |

Supplemental partition fanout (90k points, 3 partitions and 3 files):

| Metric | Value |
|---|---:|
| `StoreGateHeld` | 4,616.5 ms |
| `AppendTotal` | 734.5 ms |
| `FlushTotal` | 3,882.0 ms |
| `FlushCopyPartition` | 3,861.8 ms total, 1,287.3 ms mean across 3 files |
| `FlushPublishTruncate` | 16.5 ms |
| Persisted rows / failures | 90,000 / 0 |

## Reading

- **Flush COPY is the dominant stage** for W2 and W3 (about 73–75% of export total), and still the largest single stage for W1 (43% COPY, 50% including flush publish/truncate). The next experiment should target flush behavior before row materialization or allocator tuning.
- **Append is the second stage** (21–23% for W2/W3, 48% for W1). W1's small batches pay a large per-export fixed cost: append totals ~18.9 ms per export for only 200 rows, with appender open/close/commit alone taking ~10.2 ms and row appends ~7.1 ms; all three table appenders are created/closed even when histogram/exemplar rows are absent.
- **Materialization is small** in these runs (2–6%); allocation/GC work is not yet supported as the primary lever.
- **The store gate wait is effectively zero** because the harness has one producer and background maintenance disabled. This baseline does not measure contention with concurrent exports, ForceFlush, or compaction.
- **W3 partition fanout confirms COPY scales with file/partition work**: three 30k-row partition COPYs took 3.86 s total versus the single-batch append of 90k rows at 0.73 s. W3's exemplar-inflated rows also caused four flushes and 12 files.

## Caveats

- Single recorded run per scenario on a shared desktop host; exploratory runs differed by roughly 10%, so treat small deltas as noise.
- `ForceFlush` drives exports at an accelerated cadence; per-export fixed costs and file sizes differ from a 10 s production interval. `FlushAge` was set to 10 minutes and byte thresholds disabled, so only row thresholds triggered flushes.
- The extra recorded `ExportTotal` per scenario is the provider shutdown/empty export; `Flush*` stages count non-empty flushes only.
- Reader query timings include fresh in-memory DuckDB connection setup, matching the sample dashboard's per-request connection behavior.
- W3's real path sees one current UTC hour; cross-day and 3-hour partition fanout is measured separately through the direct store scenario.

## Next decision

E0 identified COPY as the limiter; E4a tested COPY options and isolated `map()` conversion; E4b/E4c prototyped direct-MAP Arrow staging and found native Arrow-to-MAP append cost cancels the COPY gain; E4d prototyped off-thread double-buffered COPY and cut Export p95 77–94% at the cost of a ~14 s final drain and higher W3 CPU; E1 swept flush thresholds and partition layout; E3 seeded W4 maintenance contention and found compaction costs ~10 s/~20 s CPU while cutting files 704→18 and reader query 718→135 ms. E5 tested precomputed row metadata outside the store gate and found append total gains of only −1.0%/−1.7% on W2/W3 with materialize +4–10%; rejected. E2 tested lazy appenders (W1 append −8.4% but export −1.4%, W2/W3 flat), batch splitting (4× exports: append +124%, export +56%), larger batches (append −39%, export −18%, p95 +41%), and found appender reuse across commits breaks rollback semantics; rejected for adoption. All original experiments are summarized in [`performance-experiments-summary.md`](performance-experiments-summary.md). Reports: [`performance-e4a-copy.md`](performance-e4a-copy.md), [`performance-e4b-arrow-map.md`](performance-e4b-arrow-map.md), [`performance-e4c-arrow-ingestion.md`](performance-e4c-arrow-ingestion.md), [`performance-e4d-offthread-copy.md`](performance-e4d-offthread-copy.md), [`performance-e1-flush-partition.md`](performance-e1-flush-partition.md), [`performance-e3-maintenance.md`](performance-e3-maintenance.md), [`performance-e5-precompute-metadata.md`](performance-e5-precompute-metadata.md), and [`performance-e2-appender-lifecycle.md`](performance-e2-appender-lifecycle.md). Production defaults remain unchanged. Pending decisions: adopt candidate E1 thresholds, throttle maintenance during export bursts, harden off-thread COPY for adoption, or stop.
