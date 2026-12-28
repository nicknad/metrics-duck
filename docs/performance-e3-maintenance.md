# E3: maintenance contention and redundant scans

Date: 2026-12-23. Same host/environment as E0–E4d. Raw results: `artifacts/perf/e3/`.

## Setup

W4 seed corpus: 14 active UTC dates × 50 old small fragments + 2 expired dates × 50 fragments = **800 files** (500 rows each, ~5.95 MB total, file mtimes 2 h old). Startup retention removed the 100 expired files in ~203 ms, leaving 700 active files / 350,000 rows. The W4 export run combines this corpus with the W2 export load (20 exports, 200k rows).

## Manual maintenance probe (`w4-manual`, n=3)

Two synchronous `RunMaintenanceOnce()` passes, no exports:

| Metric | Result |
|---|---:|
| Seeded files / bytes | 800 / 5.95 MB |
| Files after startup retention | 700 |
| Startup retention/recovery | 203–210 ms |
| Pass 1: compact 700 fragments | **9,400–10,547 ms**, 14 compacted groups |
| Files after pass 1 | 14 |
| Pass 2 (nothing changed) | **13–20 ms**, 0 compacted groups |
| Persisted rows | 350,000 exact |
| Process CPU during pass 1 | ~19–21 s across cores |

Compaction of 700 fragments is a multi-second, multi-core operation; the second pass over 14 compacted files is tens of milliseconds. The implementation already skips `compact-*` outputs and does not repeat full compaction work, so no heavy redundant second-pass scan was observed.

## Export contention (`w4`, n=3 alternating cycles)

Compaction timer interval was set to 500 ms so one pass overlaps the rapid W2 exports; after the last export the harness waits for background maintenance (`RunMaintenanceOnce`, which waited 4.6–5.1 s for the background pass to finish, then ran a cheap no-op pass).

| Metric | Maintenance off | Maintenance on | Delta |
|---|---:|---:|---:|
| Files after run | 704 (700 seed + 4 new) | **18** (14 compacted + 4 new) | −97.4% |
| Dataset bytes | 5.38 MB | **403 KB** | **−92.5%** |
| Wall clock incl. maintenance wait | 21,477 ms | 27,540 ms | **+28.2%** |
| Export total | 20,752 ms | 21,944 ms | **+5.8%** |
| Append total | 4,149 ms | 5,454 ms | **+31.5%** |
| COPY total | 16,032 ms | 15,939 ms | ~same |
| `ProviderForceFlush` p50 | 201 ms | 236 ms | +17% |
| p95 | 8,239 ms | 8,186 ms | ~same |
| p99 | 8,271 ms | 8,371 ms | ~same |
| Process CPU | 33,688 ms | 46,016 ms | **+36.6%** |
| Reader query median | **718 ms** | **135 ms** | **−81.2%** |
| Row / failure checks | PASS / 0 | PASS / 0 | — |

The 4.6–5.1 s completion wait is mostly waiting for the already-running background pass; excluding it, export-phase wall increase was ~7%, with append CPU contention the clearest cost. Compaction did not noticeably change flush p95/p99, which remain dominated by the W2 COPY work.

## Conclusion

- Maintenance contention is real but bounded: one 700-fragment compaction costs ~10 s wall and ~20 s CPU, slows concurrent append work (~32% here), raises CPU ~37%, and adds ~7% export-phase wall time under forced overlap. It does not materially change flush-tail p50/p95/p99 in this run.
- Compaction pays for itself for readers: 704 → 18 files, 5.38 MB → 403 KB, reader query 718 → 135 ms.
- No heavy redundant scan was observed after compaction: the second pass is 13–20 ms vs ~10 s for pass 1. The remaining optimization opportunity is **scheduling/limiting compaction overlap with export bursts** (e.g. pause/throttle during bursts), not rewriting the pass loop.
- Defaults unchanged; W4 seed/probe and E3 flags are harness-only. Existing tests remain green.

## Artifacts

- Manual probe: `w4-manual-c1..c3.json`
- Paired export runs: `w4-maint-off-c1..c3.json`, `w4-maint-on-c1..c3.json`
- Harness additions: `W4Seed.cs`, `MaintenanceProbe.cs`, `--enable-maintenance`, `--compaction-interval-ms`, `--compaction-min-age-ms`, `w4`/`w4-manual` scenarios.
