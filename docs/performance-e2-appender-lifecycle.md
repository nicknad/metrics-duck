# E2: appender lifecycle and transaction-boundary sweep

Date: 2026-12-23. Same host/environment as E0–E5. Raw runs: `artifacts/perf/e2/`.

## Setup

W1 showed ~18.9 ms append per 200-row export, with ~10.2 ms in appender open/close/commit. E2 tests:

1. **Lazy appenders** (`lazy-appenders` internal arm): create only appenders for tables that have rows in the batch (normally points, histograms, and exemplars appenders are all created/closed).
2. **Batch splitting** (`--max-export-batch-size 50`): split W1's 200 points into four Export calls/transactions per iteration (31 → 121 exports, same 6,000 rows and 6 files).
3. **Fewer transactions** (`w1-big`): 20 instruments × 50 series = 1,000 points/export, 6 exports = 6,000 rows and 6 files (vs W1's 30 exports × 200).
4. **Appender reuse across transactions**: direct DuckDB probe.

All harness runs passed exact row checks with zero failure events.

## Results

### Lazy appenders (W1 n=5; W2 n=3; W3 n=2)

| Workload | Metric | default | lazy-appenders | Delta |
|---|---|---:|---:|---:|
| W1 | Append total | 572.0 ms | 524.0 ms | **−8.4%** |
| | Appender open | 27.5 ms | 8.4 ms | −69% |
| | Appender close | 211.0 ms | 196.2 ms | −7.0% |
| | Export total | 1,250 ms | 1,233 ms | −1.4% |
| | p50 / p95 | 23.0 / 133.1 ms | 20.7 / 133.7 ms | p95 ~same |
| | Wall clock | 1,417 ms | 1,394 ms | −1.6% |
| W2 | Append total | 4,186 ms | 4,752 ms | +13.5% (noisy/host) |
| | Export total | 21,402 ms | 21,910 ms | +2.4% |
| W3 | Append total | 4,406 ms | 4,408 ms | ~same |
| | Export total | 22,505 ms | 22,622 ms | +0.5% |

Lazy appenders save the two empty appender lifecycle costs on W1, but only ~1–2% of export/wall and no p95 improvement; W2/W3 see no gain. Below the adoption gate.

### Batch splitting (W1, n=3)

| Metric | default (31 exports) | split50 (121 exports) | Delta |
|---|---:|---:|---:|
| Wall clock | 1,439 ms | 2,172 ms | **+51%** |
| Export total | 1,280 ms | 2,002 ms | **+56%** |
| Append total | 583 ms | 1,308 ms | **+124%** |
| Appender open | 33.1 ms | 104.9 ms | +217% |
| Appender close | 216.1 ms | 626.9 ms | +190% |
| Commit | 90.9 ms | 274.1 ms | +202% |
| p50 | 22.4 ms | 45.3 ms | +102% |
| Files / rows | 6 / 6,000 | 6 / 6,000 | same |

Fixed per-Export transaction/appender cost is substantial: four times as many transaction boundaries more than doubles append and adds ~56% export time for the same persisted rows.

### Fewer transactions (`w1-big`, n=3 vs W1 default)

| Metric | W1 default (30×200 rows) | w1-big (6×1,000 rows) | Delta |
|---|---:|---:|---:|
| Export total | 1,250 ms | 1,024 ms | **−18%** |
| Append total | 572 ms | 349 ms | **−39%** |
| Appender close | 211 ms | 86 ms | −59% |
| Commit | 91 ms | 38 ms | −58% |
| p50 | 23 ms | 170 ms | larger individual batch |
| p95 | 133 ms | 188 ms | +41% |
| Files / rows | 6 / 6,000 | 6 / 6,000 | same |

Fewer, larger transactions reduce fixed overhead as predicted, but raise per-export p50/p95 because each flush/export carries more work. This is a workload-shape tradeoff, not an unconditional code win.

### Appender reuse probe (`artifacts/perf/e2/appender-reuse-probe.txt`)

Keeping a DuckDB appender open across COMMIT/ROLLBACK is unsafe:

- Rows appended before/after several COMMITs remain invisible (`count=0`) until `Close()`.
- Appending inside a transaction followed by `ROLLBACK` still persists the row after `Close()` (`count=3`).
- After `Close()` the appender cannot be reused (`Appender is already closed`).

So cross-transaction appender reuse is rejected; a DuckDB appender must be closed within the transaction whose atomicity it participates in. The only safe appender-lifecycle optimization tested is lazy per-table creation.

## Verdict

- **Reject cross-transaction appender reuse** (breaks visibility and rollback).
- **Reject lazy appenders for default adoption**: W1 append −8.4% but export/wall −1.4/−1.6%, p95 unchanged, no W2/W3 gain.
- **Transaction boundaries matter**: splitting transactions +51% wall; fewer/larger batches −18% wall but +41% p95. This is configuration/workload tuning, not a transparent code optimization.
- No production defaults/public API changed; `UseLazyAppenders` / `lazy-appenders` arm stay internal and off. Existing tests pass (72/72).
