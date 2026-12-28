# Split and optimize Arrow ingestion cost experimentally

E4b proved direct-MAP staging cuts COPY ~6×, but Arrow record-batch construction and ingestion moved about 13 seconds into append, leaving total W2 export time neutral (+1.0%) and W3 within noise (−1.6%) with ~2–3× allocation and higher CPU. COPY is already solved; the remaining question is whether Arrow ingestion can be made cheaper enough to clear the ≥10% export gate.

## Decision

Instrument the Arrow arm to separate managed record-batch construction from `DuckDBArrowAppender.AppendBatch`, close, and commit per table. Then test experiment-only ingestion optimizations (for example pre-sized/reused buffers, cheaper string/map construction, or larger batching) behind the existing internal `UseArrowMapStaging` path, validating with alternating W2/W3 runs.

## Approval bounds

- Approved action: add profiling stages and experiment-only Arrow ingestion optimizations in the internal path and harness.
- Not approved: making Arrow staging the default, changing public options, changing the Parquet schema/ZSTD contract, or replacing the normal appender path.
- Reversible: Arrow optimization code remains behind the internal experiment flag; remove or keep off if it does not clear the gate.

## Success gate

Same as E4b: alternating W2/W3 runs must improve COPY or export time by ≥10% beyond noise, preserve exact row counts, zero failure events, and the existing Parquet schema/query contract, and report allocation/CPU tradeoffs. Only then propose promotion.

## Evidence

Full report: `docs/performance-e4c-arrow-ingestion.md`; raw artifacts under `artifacts/perf/e4c/`.

- W2 Arrow append split (17,505 ms total): native `AppendBatch` 12,606 ms (72.0%), managed build 2,061 ms (11.8%), close 1,695 ms (9.7%), commit 931 ms (5.3%). Native per-table: points 10,134 ms, histograms 2,472 ms.
- Native plain Arrow append is fast (~39 ms for 8k scalar rows), while an 8-entry MAP column costs 427 ms for 8k rows and 1,847 ms for 80k rows; the native MAP conversion is the bottleneck, not our builders.
- Larger-batch probe: ten 8k-point batches = 4,125 ms total vs one 80k-point batch = 3,775 ms; native append stayed ~2.9–3.0 s. Buffering/batching cannot remove the native map cost.
- Managed build elimination ceiling: zeroing all managed build (2,061 ms) leaves W2 export ~18.5 s vs 19.7 s default (~6% gain), below the 10% gate.
- `dotnet test ... -f net11.0 -c Release`: 72 passed, 0 failed after profiling stages were added.

## Status

Direct-MAP Arrow staging is parked: none of the approved ingestion optimizations can clear the gate with DuckDB 2.0.1. `UseArrowMapStaging` remains internal and off; production defaults unchanged. Next decision is off-gate/double-buffered COPY, a DuckDB dependency upgrade experiment, or stop/park optimization.
