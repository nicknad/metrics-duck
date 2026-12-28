# E4c: Arrow ingestion cost split

Date: 2026-12-23. Environment unchanged from E0–E4b. Raw artifacts are under `artifacts/perf/e4c/`.

## Question

E4b showed direct-MAP Arrow staging cuts COPY ~6× but loses the gain in Arrow append. E4c splits that append cost into managed Arrow build vs native `DuckDBArrowAppender.AppendBatch`, close, and commit, then estimates whether pre-sized/reused buffers, larger batches, or cheaper string/map construction can close the gap.

## W2 append split (`profile-w2-arrow-map.json`)

Each stage is summed over 20 exports; export total was 20,608 ms.

| Stage | Total | Share of append (17,505 ms) |
|---|---:|---:|
| **Native `AppendBatch` points** | 10,134 ms | 57.9% |
| **Native `AppendBatch` histograms** | 2,472 ms | 14.1% |
| **Native total** | **12,606 ms** | **72.0%** |
| Managed build points | 1,456 ms | 8.3% |
| Managed build histograms | 606 ms | 3.5% |
| Managed build total | 2,061 ms | 11.8% |
| Appender close | 1,695 ms | 9.7% |
| Transaction commit | 931 ms | 5.3% |
| Appender open | 10 ms | 0.1% |

The dominant cost is native DuckDB conversion of the Arrow MAP columns, not our managed Arrow builders. Even eliminating all managed build time entirely (2,061 ms) would leave the W2 export at ~18.5 s versus the 19.7 s default median — roughly 6% better, below the ≥10% gate. Pre-sizing/reusing builders or cheaper string construction therefore cannot by itself clear the gate.

## Native MAP cost vs plain Arrow append

`ingestion-probe.txt`:

| Payload | 8k rows native | 80k rows native |
|---|---:|---:|
| Plain scalar Arrow columns | 39 ms | 7 ms (warm run) |
| One `MAP<VARCHAR,VARCHAR>` column (8 entries/row) | 427 ms | 1,847 ms |

Native map conversion is tens of microseconds per row even at a large batch shape, unlike plain scalar Arrow columns. The W3 profile mirrors this: exemplars/maps hit the same native conversion path.

## Larger-batch probe

`large-batch-probe.txt` compares ten 8k-point batches versus one 80k-point batch, all with two MAP columns per point, against the real staging table/Arrow builders:

| Shape | Build | Native append | Close | Commit | Total |
|---|---:|---:|---:|---:|---:|
| 10 × 8k points | 565 ms | 2,839 ms | 434 ms | 287 ms | 4,125 ms |
| 1 × 80k points | 290 ms | 2,957 ms | 305 ms | 224 ms | 3,775 ms |

Larger batches reduce fixed build/close/commit overhead by ~8.5% total for points; native MAP append is essentially unchanged (~2.9–3.0 s). Batching across exports would require buffering rows outside DuckDB staging and does not remove the per-row native map cost.

## Verdict

**Park direct-MAP Arrow staging.** It proves the COPY diagnosis and improves flush p95, but DuckDB 2.0.1's native Arrow-to-MAP append cost (~34–40 µs per map row) replaces the `map()` COPY cost one-for-one. None of the approved ingestion optimizations (pre-sized/reused buffers, larger batches, cheaper string/map construction) can clear the ≥10% total-export gate within this design.

No production defaults changed; `UseArrowMapStaging` stays internal and off.

## Options after E4c

1. **Off-gate / double-buffered COPY (next candidate if flush blocking is the production pain):** keeps the fast existing array appender and decouples COPY from `Export`; improves Export p95/latency, does not eliminate total COPY CPU or the 73–75% total work share.
2. **Re-evaluate direct-MAP on a newer DuckDB/DuckDB.NET:** requires a dependency upgrade decision and re-running the same probes; current pinned package is 2.0.1.
3. **Stop optimization / retain defaults:** avoid further complexity; document no direct-MAP gain on this version.
