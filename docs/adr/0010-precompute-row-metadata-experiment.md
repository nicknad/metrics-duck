# E5 precompute row metadata outside the store gate

E0/E3 leave append as the second-largest stage (21–48% of export time) and the serialized `store.gate` path still recomputes byte estimates and partition keys per row during append. E5 tests moving that metadata preparation to materialization before the gate.

## Decision

Add an experiment-only internal `UsePrecomputedRowMetadata` option and harness arm `precompute`. Materialization computes and stores each row's estimated bytes and partition key; append reads them instead of recomputing under `store.gate`. Default behavior and public API remain unchanged.

## Approval bounds

- Approved action: internal option/arm, record metadata fields, materializer/store wiring, and W1–W3 comparisons.
- Not approved: making precompute the default or changing record/Parquet schema contracts until measured results justify it.
- Reversible: option off by default; all changes stay internal.

## Success gate

Alternating runs should show a measurable reduction in append CPU/time or export tail beyond host noise, with no row/schema changes. Per the original E5 proposal, reject or leave off if append CPU or export p95 improves by <5%.

## Evidence

Full report: `docs/performance-e5-precompute-metadata.md`; raw runs under `artifacts/perf/e5/`.

- W1 (n=5): export total 1,273→1,270 ms, append total 571.0→580.3 ms, wall ~same; no gain.
- W2 (n=3): append total 4,608.8→4,562.1 ms (−1.0%), append rows −4.1%, materialize +3.8%; raw wall/export/copy shifts were COPY host drift (copy 17,306→15,849 ms), not precompute.
- W3 (n=5): append total 4,309.9→4,235.7 ms (−1.7%), append rows −4.3%, materialize 1,043.7→1,147.7 ms (+10.0%), export total −0.3%, p95 +0.8%, CPU flat. One host outlier included; medians reported.
- All runs passed row checks with zero failure events; existing tests 72/72 passed.

## Status

Rejected for default adoption: below the 5% gate and materially shifts a small cost into materialization. `UsePrecomputedRowMetadata` and the `precompute` arm remain internal/off; defaults unchanged.
