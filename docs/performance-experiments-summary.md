# Performance experiment summary (E0–E5)

Date: 2026-12-23 (experiment results); status updated 2026-12-28 after the off-thread defect-fix pass. Same host throughout: Windows 10.0.26300, .NET 11.0.1, 16 logical processors, workstation GC. All experiments were harness-only or internal experiment-option-gated; **no production defaults, public API, schema, or codec changed**. Existing tests at experiment time: 72 passed, 0 failed; after the 2026-12-28 fix pass: 95 passed, 0 failed on `net10.0` and `net11.0`.

## Results by experiment

| Experiment | What was tested | Key measured result | Verdict |
|---|---|---|---|
| **E0** profile / baseline | Stage split W1–W3 | COPY was 72–74% of W2/W3 export total; append 21–23%; materialize 2–6% | Limiter = synchronous COPY |
| **E4a** COPY settings | Threads, preserve order, row group, ZSTD level | Best COPY change −3.4% at +211% bytes; W3 no gain | Rejected; isolated `map()` conversion as real cost |
| **E4b** Arrow direct-MAP | Stage `MAP` columns directly via Arrow | COPY 6.1–6.6× faster, but append +317–339%; total export neutral | Rejected; net no gain |
| **E4c** Arrow ingestion split | Native vs managed, batching | Native Arrow-to-MAP `AppendBatch` = 72% of append; larger batches −8.5% total at best | Parked; upstream map conversion dominates |
| **E4d** off-thread COPY | Double-buffered staging + background worker | Export p95 −94% (W2) / −77% (W3); wall −9.3% / −4.0%; final drain ~14 s; W3 CPU +15% | Latency win proven; adoption blockers largely fixed 2026-12-28 (global bounds, infinite-deadline wait, worker drain-on-dispose, failed-buffer retention, timeout diagnostics, unit tests) — adoption decision still open |
| **E1** flush/partition sweep | Row/byte/age thresholds, `PartitionByHour` | W2 200k row threshold + aligned byte threshold: wall −23.6%, COPY −31%, files 4→2; W3 400k risks >10 s flush; hourly partitions +50% files/bytes | Candidate W2-like defaults; no default changed |
| **E3** maintenance contention | 800-file W4 seed, manual vs background | Compaction ~10 s/~20 s CPU; files 704→18, bytes −92.5%, reader query 718→135 ms; second pass 13–20 ms | Contention bounded; throttling during export bursts is next option |
| **E5** precompute metadata | Byte estimate + partition key outside gate | Append −1.0% (W2) / −1.7% (W3), materialize +4–10%, export tail flat | Rejected (<5% gate) |
| **E2** appender lifecycle | Lazy appenders, split/larger batches, reuse | Split 4× exports: append +124%, export +56%; larger batches: append −39%, export −18%, p95 +41%; lazy: append −8.4% W1 but export −1.4%, W2/W3 flat; reuse breaks rollback semantics | Lazy rejected; reuse unsafe; boundaries matter as workload tradeoff |

## What is actually available now

1. **No default-changing optimization has cleared adoption gates.**
2. **Best proven latency lever (prototype):** E4d off-thread double-buffered COPY cuts Export p95 77–94% and p99 76–94%, with ~14 s drain moved to `ForceFlush`/shutdown and ~15% W3 CPU contention. The 2026-12-28 fix pass added global staging bounds (pending/failed buffers count against the caps, with backpressure), fixed the infinite-deadline pending-wait and dispose-drain semantics, retains failed sealed buffers for terminal accounting instead of destroying them, records wrapper timeout failures, and added `DoubleBufferedMetricStoreTests`. Still open before adoption: failure *retry* parity with the single-store path (worker faults still latch), seal-time store creation under the staging gate, and running the worker on the threadpool instead of a dedicated thread.
3. **Best config-only lever (W2-like):** E1 row threshold 200k with aligned byte threshold (~256 MiB, bounded by staging cap) reduces wall ~24% and COPY ~31%. W3 should stay at 100k (or 50k for lower tail at cost of more files). Keep `PartitionByHour=false`.
4. **Maintenance tradeoff:** compaction costs ~10 s but is essential for reader performance/fragmentation; an optional scheduling/throttling pass during export bursts is the remaining maintenance idea.
5. **Closed lines:** COPY options, Arrow direct-MAP, Arrow ingestion tuning, precomputed row metadata, lazy appenders, appender reuse across transactions.

## Artifacts

- Baseline: `docs/performance-baseline.md`, `artifacts/perf/baseline-w*.json`
- E4a: `docs/performance-e4a-copy.md`, `artifacts/perf/e4a/`
- E4b: `docs/performance-e4b-arrow-map.md`, `artifacts/perf/e4b/`
- E4c: `docs/performance-e4c-arrow-ingestion.md`, `artifacts/perf/e4c/`
- E4d: `docs/performance-e4d-offthread-copy.md`, `artifacts/perf/e4d/`
- E1: `docs/performance-e1-flush-partition.md`, `artifacts/perf/e1/`
- E3: `docs/performance-e3-maintenance.md`, `artifacts/perf/e3/`
- E5: `docs/performance-e5-precompute-metadata.md`, `artifacts/perf/e5/`
- E2: `docs/performance-e2-appender-lifecycle.md`, `artifacts/perf/e2/`
- ADRs: `docs/adr/0003` through `0011`
- Harness: `tests/MetricsDuck.Perf/`

## Caveats

Single desktop host with visible 10–50% run-to-run/load variance; W1 is small/startup-sensitive, W3 was noisy (one 13.8 s outlier); accelerated `ForceFlush` cadence rather than wall-clock 10 s periodic reader; W4 seeded synthetic corpus; the E4d measurements predate the 2026-12-28 failure-semantics fixes, so its numbers describe latency only — the hardened paths are covered by unit tests, not re-measured. Treat small deltas as noise until reproduced on a quiet, production-like runner.
