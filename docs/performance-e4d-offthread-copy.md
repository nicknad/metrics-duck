# E4d: off-thread double-buffered COPY prototype

Date: 2026-12-23. Same environment as E0–E4c. Raw runs are under `artifacts/perf/e4d/`.

## Question

E0/E4a/E4b/E4c left COPY at 73–75% of W2/W3 export time and blocked `Export` synchronously. E4d tests an internal double-buffered prototype: when a flush is due, the active staging store is sealed to a serialized background worker and a fresh store becomes active, so `Export` returns after staging while COPY runs off-thread. All child stores share the file publication gate used by maintenance. Defaults are unchanged.

Harness arm: `offthread` (`UseOffThreadFlushExperiment=true`). The harness now also records total wall-clock time for the provider lifecycle and the final `ForceFlush` wait.

## Paired results

Three alternating cycles per workload, separate process per run, default vs `offthread`. All runs passed exact row checks with zero failure events.

### W2

| Metric | default median (range) | offthread median (range) | Delta |
|---|---:|---:|---:|
| `ProviderForceFlush` p50 | 217 ms | 215 ms | ~same |
| `ProviderForceFlush` p95 | 7,899 ms | 447 ms (333–503) | **−94.3%** |
| `ProviderForceFlush` p99 | 8,138 ms | 459 ms (370–529) | **−94.4%** |
| Export total (`ExportTotal`) | 20,739 ms | 4,994 ms (4,406–5,070) | **−75.9%** |
| Background COPY total | 15,649 ms | 15,903 ms | +1.6% |
| Final `ForceFlush` wait | 0.14 ms | 13,883 ms | +13.9 s drain |
| Wall clock (provider lifecycle) | 21,380 ms (20,785–21,445) | 19,401 ms (18,871–20,464) | **−9.3%** |
| CPU | 24,047 ms | 24,281 ms | +1.0% |
| Allocated bytes | 116.3 MB | 116.4 MB | ~same |

### W3

| Metric | default median (range) | offthread median (range) | Delta |
|---|---:|---:|---:|
| `ProviderForceFlush` p50 | 2,731 ms | 678 ms | **−75.2%** |
| `ProviderForceFlush` p95 | 4,776 ms | 1,088 ms (1,061–1,317) | **−77.2%** |
| `ProviderForceFlush` p99 | 4,923 ms | 1,182 ms (1,161–1,449) | **−76.0%** |
| Export total (`ExportTotal`) | 20,881 ms | 5,556 ms (5,504–6,784) | **−73.4%** |
| Background COPY total | 15,697 ms | 17,880 ms (16,111–21,045) | **+13.9%** |
| Final `ForceFlush` wait | 0.17 ms | 14,450 ms | +14.5 s drain |
| Wall clock (provider lifecycle) | 22,057 ms (21,269–22,821) | 21,170 ms (19,484–25,195) | **−4.0%** (one run slower than default) |
| CPU | 24,875 ms | 28,500 ms | **+14.6%** |
| Allocated bytes | 185.8 MB | 186.0 MB | ~same |

## Reading

- **Export latency goal met:** moving COPY off the Export path cuts `ProviderForceFlush` p95 by 94% on W2 and 77% on W3, and cuts ExportTotal by 73–76%. Periodic exports no longer pay the multi-second COPY stall.
- **Total work is not reduced:** COPY still takes ~16 s on W2 and ~18 s on W3 (noise/contention makes W3 slightly higher), and the drain moves to the final `ForceFlush`/shutdown wait (~14 s). Wall-clock time only improves modestly on W2 (−9%) and is inconsistent on W3 (−4% median, one slower run), because append overlaps with background COPY but CPU contention rises.
- **Resource cost:** allocations are flat; W3 CPU rises ~15% during overlap. Working set is similar.
- **Correctness in the measured path:** all row counts exact, zero failure events, same final files/bytes and Parquet schema (the normal store/staging path is unchanged; only scheduling changes). Existing default-path tests pass: 72 passed, 0 failed.

## Prototype limits

- Bounds (`MaxStagedRows`/`MaxStagedBytes`) apply per active/sealed store, not across the whole queued set; the unbounded channel can hold multiple sealed buffers.
- Failure-path semantics are not complete: background flush failure marks a worker failure, but rollback//close/cancellation under timeout and terminal-dispose abandonment are not covered by new tests.
- The serialized worker has no cancellation of an in-flight COPY; shutdown/ForceFlush waits for it (bounded by existing deadline paths in the wrapper's coarse wait, but not stress-tested).
- The harness invokes `ForceFlush` rapidly, so multiple buffers can queue; a real 10 s periodic reader has more time between flushes.

## Verdict

The prototype demonstrates the expected latency win and a modest total wall improvement on W2, but it is not ready for default adoption. Keep it behind the internal `UseOffThreadFlushExperiment` flag. If adopted later, it needs global staging bounds, background-failure/rollback semantics, timeout/cancellation coverage, and concurrent lifecycle tests.
