# E5: precomputed row metadata outside the store gate

Date: 2026-12-23. Same host/environment as E0–E4d. Raw runs: `artifacts/perf/e5/`.

## Setup

Experiment-only internal `UsePrecomputedRowMetadata` / harness arm `precompute`:

- `MetricBatch.Add` stores the already-computed byte estimate on each materialized record.
- `MetricBatchMaterializer` precomputes each record's `PartitionKey` during materialization, before `store.gate`.
- Append reads cached `EstimatedBytes` / `Partition` instead of recomputing them under the gate.
- Default behavior and public API unchanged; records still persist the same schema.

## Results

All runs passed exact row checks with zero MetricsDuck failure events.

### W1 (n=5 alternating cycles)

| Metric | default | precompute | Delta |
|---|---:|---:|---:|
| Wall clock | 1,437 ms | 1,432 ms | ~same |
| Export total | 1,273 ms | 1,270 ms | ~same |
| Materialize | 24.1 ms | 26.2 ms | +8.7% |
| Append total | 571.0 ms | 580.3 ms | +1.6% |
| Append rows | 195.9 ms | 223.4 ms | noisy/worse |
| CPU | 3,375 ms | 3,422 ms | +1.4% |

### W2 (n=3 alternating cycles)

| Metric | default | precompute | Delta |
|---|---:|---:|---:|
| Wall clock | 23,109 ms | 21,666 ms | −6.2% raw, dominated by COPY host drift |
| Export total | 22,486 ms | 21,032 ms | −6.5% raw |
| COPY total | 17,306 ms | 15,849 ms | **−8.4%** (unrelated to precompute) |
| Materialize | 500.2 ms | 519.3 ms | +3.8% |
| Append total | 4,608.8 ms | 4,562.1 ms | **−1.0%** |
| Append rows | 1,955.2 ms | 1,875.6 ms | −4.1% |
| CPU | 25,844 ms | 24,312 ms | −5.9% (same host drift) |

Per-cycle COPY varied by ±1.5 s in the same direction as export/wall, while append differences were only −47/+218/+44 ms. The apparent wall/export gain is host/COPY drift, not precompute; append total is below the 5% gate.

### W3 (n=5 alternating cycles)

| Metric | default | precompute | Delta |
|---|---:|---:|---:|
| Wall clock | 22,705 ms | 22,931 ms | +1.0% |
| Export total | 21,472 ms | 21,404 ms | −0.3% |
| Materialize | 1,043.7 ms | 1,147.7 ms | **+10.0%** |
| Append total | 4,309.9 ms | 4,235.7 ms | **−1.7%** |
| Append rows | 1,953.8 ms | 1,868.9 ms | −4.3% |
| COPY total | 16,006 ms | 16,032 ms | ~same |
| p95 | 4,732 ms | 4,768 ms | +0.8% |
| CPU | 26,312 ms | 26,344 ms | ~same |

One W3 precompute run was a host outlier (wall 13.8 s vs peer ~21–23 s); medians over 5 cycles are reported. Precompute moves ~104 ms into materialization (+10%) and saves ~85 ms in append rows, leaving append total ~−1.7% and export ~−0.3%, below the 5% gate.

## Conclusion

`ByteEstimate.For` and `PartitionKey.From` are too cheap relative to native DuckDB append/appender-close/commit to matter. Moving them before the gate costs a little in materialization and saves only ~1–2% (noise on W1/W2), with no export-tail gain. Reject for default adoption; keep the internal option/arm off as experiment evidence. No production defaults or public API changed; existing tests remain green (72 passed, 0 failed).

## Artifacts

- Paired runs: `artifacts/perf/e5/{w1,w2,w3}-c*-{default,precompute}.json`
- ADR: `docs/adr/0010-precompute-row-metadata-experiment.md`
