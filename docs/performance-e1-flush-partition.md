# E1: flush threshold and partition sweep

Date: 2026-12-23. Same host/environment as E0–E4d. Raw results are under `artifacts/perf/e1/`. All runs passed exact row checks with zero MetricsDuck failure events.

Harness additions: `--flush-age-ms`, `--flush-row-threshold`, `--flush-byte-threshold`, `--partition-by-hour`, `--iteration-delay-ms`, and `--scenario w3-real` (W3 exporter path without the supplemental partition-fanout scenario).

## W1 row-threshold sweep (3 cycles, n=3 each)

| `FlushRowThreshold` | Files | File bytes | Wall median | `ExportTotal` | COPY | p95 | Reader query |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 500 | 10 | 43.0 KB | 1,498 ms | 1,339 ms | 626 ms | 99 ms | 125 ms |
| 1,000 (harness baseline) | 6 | 26.3 KB | 1,380 ms | 1,228 ms | 558 ms | 132 ms | 115 ms |
| 2,500 | 3 | 16.8 KB | 1,309 ms | 1,071 ms | 467 ms | 139 ms | 104 ms |
| 6,000 | 1 | 8.5 KB | 1,214 ms | 1,046 ms | 440 ms | 26 ms | 91 ms |

Larger W1 thresholds reduced file count, bytes, total wall time, and COPY time; p95 tracks the individual flush size rather than total work (threshold 6,000 is one flush and looks best because the whole workload is small).

## W2 row-threshold sweep (n=4 for 100k/200k, n=2 for 25k/50k)

| `FlushRowThreshold` | Files | File bytes | Wall median (range) | Export total | COPY | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 25,000 | 14 | 492 KB | 21,812 ms | 19,545 ms | 16,468 ms | 2,839 ms | 2,920 ms |
| 50,000 | 8 | 444 KB | 27,860 ms (spike; one 21,056 ms) | 27,056 ms | 20,703 ms | 6,193 ms | 6,691 ms |
| 100,000 (harness baseline) | 4 | 171.7 KB | 20,851 ms (18,784–26,144) | 20,220 ms | 15,096 ms | 7,740 ms | 7,845 ms |
| 200,000 | 2 | 160.4 KB | **15,940 ms** (15,510–16,545) | **15,276 ms** | **10,415 ms** | 1,104 ms | 8,705 ms |

At 200k, all 200k rows flush once at the end: files 4→2, bytes −6.6%, wall −23.6%, export total −24.5%, and COPY −31.0%. The p95 drop is a sample-count artifact (one flush is the max; p99 remains the single-flush tail at ~8.7 s). CPU/allocation were effectively unchanged. Smaller thresholds (25k/50k) produced more files, much larger compressed output, and no wall benefit.

### W2 byte-threshold screen (single run each, row threshold 200k)

| `FlushByteThreshold` | Files | Wall | p50 | p95 | File bytes |
|---:|---:|---:|---:|---:|---:|
| 8 MiB | 40 | 20,798 ms | 1,007 ms | 1,139 ms | 759 KB |
| 32 MiB | 14 | 21,727 ms | 222 ms | 2,665 ms | 492 KB |
| 64 MiB (production default) | 8 | 22,150 ms | 208 ms | 5,362 ms | 313 KB |
| 128 MiB | 4 | 24,503 ms | 208 ms | 1,116 ms | 172 KB |
| 256 MiB | 2 | 15,900 ms | 222 ms | 956 ms | 160 KB |

The default 64 MiB byte trigger fires before a 200k row threshold on the W2 tag shape, negating the row-threshold gain. A row-threshold change must be paired with an aligned byte threshold (or the byte trigger disabled); the current 256 MiB hard staging cap still bounds memory.

## W3 row-threshold sweep (n=2 each; host noisy)

| `FlushRowThreshold` | Files | File bytes | Wall | Export total | COPY | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50,000 | 24 | 761 KB | 26,007 ms | 24,719 ms | 18,654 ms | 3,100 ms | 3,425 ms | 3,488 ms |
| 100,000 (harness baseline) | 12 | 619 KB | 27,300 ms | 25,901 ms | 19,703 ms | 3,168 ms | 6,538 ms | 7,016 ms |
| 200,000 | 6 | 450 KB | 27,167 ms | 25,688 ms | 18,527 ms | 1,022 ms | 10,045 ms | 10,251 ms |
| 400,000 | 3 | 461 KB | **21,193 ms** | **19,947 ms** | **12,739 ms** | 698 ms | 9,522 ms | 12,573 ms |

W3 trades tail latency against file count and total wall time. 50k has the lowest flush tail (p95 ~3.4 s) but 24 files and 761 KB. 400k gives 3 files, ~461 KB, the lowest wall time, and the lowest p50, but its single large flush pushes p95 to ~9.5 s and p99 to ~12.6 s — beyond the default 10 s export timeout. W3 timings also showed host spike variance (100k/200k runs ranged 22–32 s wall); treat W3 wall differences as directional only.

## Age-trigger pilot (W1, row threshold 6,000, 20 ms iteration delay)

| `FlushAge` | Files | Export total | COPY |
|---:|---:|---:|---:|
| 50 ms | 10 | 1,322–1,344 ms | 626–676 ms |
| 100 ms | 8–10 | 1,288–2,454 ms | 671–1,103 ms |
| 200 ms | 6 | 1,247–1,383 ms | 625–658 ms |

This is a relative timing probe, not a production wall-clock claim: `FlushAge` trades earlier, smaller flushes for more files. The default 30 s age with the 10 s reader would fire around the third export; no default change is justified from this short synthetic delay.

## Partition sweep (direct store, 2 dates / 3 hourly partitions, n=3)

| `PartitionByHour` | Files | File bytes | COPY median | Publish median | Query median |
|---|---:|---:|---:|---:|---:|
| `false` (daily) | 2 | 6.5 KB | 3,535 ms | 16 ms | 104 ms |
| `true` (hourly) | 3 | 9.6 KB | 3,271 ms | 16 ms | 98 ms |

Hourly partitioning added a third file and ~49% more bytes with no meaningful COPY or query gain (differences within host noise). It is a layout/pruning choice, not a performance win in this test. Default `PartitionByHour=false` should stay.

## Conclusion

- **W2-like throughput win:** raising row threshold from 100k to 200k and aligning the byte threshold to avoid the 64 MiB early trigger cut wall time ~24%, export total ~25%, COPY ~31%, files 4→2, and bytes ~7%. This is the clearest E1 win.
- **W1:** larger thresholds monotonically reduced files/bytes/wall in this workload; 6k rows was best, but small workloads are dominated by fixed overhead and p95 just reflects flush size.
- **W3:** do not naively raise the threshold; 200k/400k moves the stall into a single large flush and can exceed the 10 s export timeout. 100k or 50k is the safer tail range; 50k costs many more files.
- **Byte trigger:** production default 64 MiB can bind before a raised row threshold on tag-heavy metrics; thresholds must be tuned together with the 256 MiB staging cap in mind.
- **PartitionByHour:** no performance benefit here and +50% files/bytes in the multi-hour fanout; keep false.

No production defaults or public API changed. The harness overrides are experiment-only; the default path is untouched. Existing tests remain green.

## Candidate follow-up

If changing shipped defaults is desired, the safest candidate is a bounded profile change for W2-like workloads (e.g. row threshold 200k with byte threshold 256 MiB, or workload-specific guidance) plus re-running under realistic periodic 10 s cadence and failure/timeouts; W3's single-flush timeout risk argues against raising the global row threshold blindly.
