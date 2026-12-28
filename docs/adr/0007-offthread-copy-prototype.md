# Prototype off-thread double-buffered COPY

E4c parked direct-MAP Arrow staging because native DuckDB map ingestion matched the COPY savings. The remaining in-repo lever is to stop Parquet COPY from blocking `Export`. This must be tested without changing production defaults or lifecycle semantics.

## Decision

Add an experiment-only internal `DoubleBufferedMetricStore` behind a `UseOffThreadFlushExperiment` option. The active store stages rows; when a flush is due, it is sealed and handed to a serialized background worker while a fresh store becomes active. `Export` returns after staging; `ForceFlush`/`Shutdown` drain background work and the active store under the existing timeout/lifecycle paths.

## Approval bounds

- Approved action: internal experiment option, wrapper store, background worker, shared file publication gate, and W2/W3 measurements comparing default vs off-thread behavior.
- Not approved: making this the default, changing public options, changing Parquet schema/ZSTD contract, or altering maintenance policy.
- Known prototype scope: bounds were originally enforced per active store rather than across every queued in-flight store; failure-path semantics were exercised only where the harness/tests covered them. (Updated 2026-12-28: global bounds across active+pending+failed buffers, dispose drain/join, failed-buffer retention, and wrapper timeout diagnostics are implemented and unit-tested; adoption still requires a follow-up decision plus retry-parity work.) Any adoption requires a follow-up decision plus full failure/backpressure/shutdown test coverage.

## Success gate

Alternating W2/W3 runs must show an export latency/p95 improvement that matters to readers without changing row counts, failure counts, schema, or final dataset contents. Report total wall time, final flush wait, COPY CPU, and memory/allocation tradeoffs; a p95 win that only hides COPY by moving it to a longer final drain is not sufficient for adoption without noting that cost.

## Evidence

Full report: `docs/performance-e4d-offthread-copy.md`; raw runs under `artifacts/perf/e4d/`.

- W2 paired (3 alternating cycles): `ProviderForceFlush` p95 7,899 → 447 ms (−94.3%), p99 8,138 → 459 ms (−94.4%), ExportTotal 20,739 → 4,994 ms (−75.9%); final drain 13,883 ms; wall 21,380 → 19,401 ms (−9.3%); COPY 15,649 → 15,903 ms; CPU +1.0%; allocations flat.
- W3 paired (3 alternating cycles): p95 4,776 → 1,088 ms (−77.2%), p99 4,923 → 1,182 ms (−76.0%), ExportTotal 20,881 → 5,556 ms (−73.4%); final drain 14,450 ms; wall 22,057 → 21,170 ms (−4.0% median, one slower run); COPY 15,697 → 17,880 ms (+13.9%); CPU +14.6%; allocations flat.
- Correctness: all row checks matched with zero failure events; default-path tests 72 passed, 0 failed at experiment time (95 passed after the 2026-12-28 fix passes on `net10.0`/`net11.0`).
- Not adopted at experiment time: prototype bounds were per active/sealed store, and failure/rollback/timeout/cancellation semantics lacked new test coverage. Both were addressed on 2026-12-28: global row/byte bounds with backpressure across pending buffers; `WaitForPendingLocked` no longer treats `Timeout.Infinite` as expired (previously any `Dispose()` with a pending buffer took the failed-dispose path); `Dispose()`/`CloseForTerminalDispose` drain and join the worker before releasing the writer lock or snapshotting counts; failed sealed buffers are retained and counted instead of destroyed; wrapper gate/pending timeouts record failures; `DoubleBufferedMetricStoreTests` covers these paths deterministically. A follow-up pass added a pending sealed-buffer count cap (each sealed store is a full in-memory DuckDB database, ~11 MiB measured, so rows/bytes alone do not bound memory) and guarded all worker/wrapper logging so a throwing `ILogger` cannot kill the flush worker. Remaining before adoption: transient-failure retry parity (worker faults still latch), seal-time store creation under the gate, and the threadpool worker thread.

## Status

Export latency goal demonstrated; total CPU/work is not reduced and the drain shifts to shutdown/ForceFlush. `UseOffThreadFlushExperiment` stays internal and off. Global bounds, hardened failure/lifecycle semantics, and concurrency/timeout tests landed on 2026-12-28 (see Evidence); adoption would additionally require transient-failure retry parity and a follow-up adoption decision.
