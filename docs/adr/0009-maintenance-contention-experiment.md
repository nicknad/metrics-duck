# E3 maintenance contention and redundant-scan probe

E1 tested thresholds; E3 tests the remaining scheduled work: Parquet compaction and retention.

## Decision

Add harness-only W4 seeding and maintenance overrides, measure an isolated two-pass maintenance probe, and measure W2 export load on the seeded corpus with background maintenance off vs forced overlap.

## Approval bounds

- Approved action: harness seeding/probe, maintenance flags, and measurements.
- Not approved: production scheduler, compaction algorithm, defaults, or maintenance policy changes.
- Reversible: harness-only additions; default exporter path untouched.

## Evidence

Full report: `docs/performance-e3-maintenance.md`; raw runs under `artifacts/perf/e3/`.

- Seed: 800 files (14 active days × 50 + 2 expired days × 50, 5.95 MB); startup retention removed 100 expired files in ~203 ms; 350,000 active rows exact.
- Manual (`n=3`): pass 1 compacted 14 groups (700→14 files) in 9.4–10.5 s wall, ~19–21 s CPU; pass 2 over unchanged data took 13–20 ms with 0 groups. No heavy redundant second-pass work observed.
- Paired W4 export (`n=3`): maintenance on produced 18 files/403 KB vs off 704 files/5.38 MB (−92.5% bytes); reader query median 718→135 ms (−81.2%). Cost: wall 21.5→27.5 s (includes 4.6–5.1 s waiting for background pass), export total 20.8→21.9 s (+5.8%), append 4.15→5.45 s (+31.5%), CPU 33.7→46.0 s (+36.6%); flush p50 201→236 ms, p95/p99 ~unchanged. Row checks and zero failures passed.

## Status

Contention is real but bound to the maintenance pass; compaction provides a large reader/file/size win, and post-compaction scans are cheap. Candidate follow-up if needed: throttle/pause compaction during export bursts. No production defaults changed.
