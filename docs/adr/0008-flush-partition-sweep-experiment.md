# E1 flush-threshold and partition sweep

E4a–E4d established COPY as the dominant cost and tested COPY/code shape without changing defaults. E1 asks whether the existing flush and partition knobs can reduce cost without code changes.

## Decision

Run an experiment-only harness sweep of `FlushRowThreshold`, `FlushByteThreshold`, `FlushAge`, and `PartitionByHour` on W1–W3 and the multi-hour fanout; record results and recommend whether defaults should change.

## Approval bounds

- Approved action: add CLI overrides to the Perf harness, run sweeps, and report.
- Not approved: changing production defaults, public options, or schema from this sweep alone.
- Reversible: harness flags only; default library behavior untouched.

## Evidence

Full report: `docs/performance-e1-flush-partition.md`; raw JSON/logs under `artifacts/perf/e1/`.

- W2 (n=4): `FlushRowThreshold` 200k vs 100k cut wall 20,851→15,940 ms (−23.6%), export 20,220→15,276 ms (−24.5%), COPY 15,096→10,415 ms (−31.0%), files 4→2, bytes −6.6%. Default 64 MiB byte trigger fires earlier (~50k-row equivalent) and erases the gain unless aligned; byte sweep 8/32/64/128/256 MiB produced 40/14/8/4/2 files.
- W1 (n=3): threshold 6,000 vs 1,000 reduced files 6→1, bytes 26.3→8.5 KB, wall 1,380→1,214 ms; smaller thresholds added files and bytes.
- W3 (n=2, noisy): 50k/100k/200k/400k produced 24/12/6/3 files and p95 3.4/6.5/10.0/9.5 s; 400k p99 ~12.6 s exceeds the 10 s export timeout, while 50k costs 761 KB. Do not blindly raise global row threshold.
- Partition: direct 2-date/3-hour fanout with hourly partitions produced 3 files/9.6 KB vs 2 files/6.5 KB daily (+50% files/bytes) with no COPY/query gain in n=3; keep `PartitionByHour=false`.
- Age: short-delay W1 pilot confirms age timing trades smaller earlier flushes for more files; synthetic timing only, no default recommendation.
- All E1 runs: exact row checks and zero failure events.

## Status

Candidate W2-like setting: row threshold 200k with an aligned byte threshold (up to the 256 MiB staging cap); no defaults changed pending a decision on production-cadence validation and W3 tail risk.
