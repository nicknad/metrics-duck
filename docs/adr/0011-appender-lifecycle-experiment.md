# E2 appender lifecycle and transaction-boundary experiment

E2 follows W1's ~10 ms per-export open/close/commit fixed cost.

## Decision

Test lazy per-table appender creation, batch splitting through `MaxExportBatchSize=50`, fewer larger transactions (`w1-big`), and cross-transaction appender reuse.

## Approval bounds

- Harness and experiment-only internal option/arm; no public API/default/schema changes.
- Reuse prototype stays a probe only; no production reuse design adopted.

## Evidence

Full report: `docs/performance-e2-appender-lifecycle.md`; raw runs under `artifacts/perf/e2/`.

- Lazy appenders (W1 n=5): append 572→524 ms (−8.4%), open 27.5→8.4 ms (−69%), but export total 1,250→1,233 ms (−1.4%), p95 flat, wall −1.6%; W2 noisy/non-beneficial, W3 flat. Rejected below gate.
- Split50 (W1 n=3): 31→121 exports for same 6,000 rows/files; append 583→1,308 ms (+124%), export 1,280→2,002 ms (+56%), wall +51%, p50 22→45 ms. Fixed transaction cost is real.
- W1-big (6×1,000 vs 30×200 rows, n=3): export 1,250→1,024 ms (−18%), append 572→349 ms (−39%) but p95 133→188 ms (+41%). Workload tradeoff, not universal win.
- Reuse probe: open appender across COMMIT/ROLLBACK hides rows until `Close()` and still persists rows appended in a rolled-back transaction after close; cannot reuse after close. Rejected as unsafe.
- All harness checks matched rows with zero failures; existing tests 72/72.

## Status

No E2 change adopted; lazy option remains off. This closes the original E0–E5 experiment set.
