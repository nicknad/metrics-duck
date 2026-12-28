# Test COPY settings before changing flush architecture

E0 showed flush COPY is the dominant export stage: 43% of W1 and 72–74% of W2/W3 export total, with materialization only 2–6%. The next experiment should therefore isolate DuckDB COPY cost before changing thresholds, staging representation, or concurrency.

## Decision

Run E4a on the existing W2/W3 harness with experiment-only, non-public COPY settings that preserve the ZSTD Parquet contract: DuckDB connection threads, `preserve_insertion_order`, `ROW_GROUP_SIZE`, and ZSTD `COMPRESSION_LEVEL`. Screen single-factor arms, then validate the best candidates with alternating repeated runs. Keep the production defaults unchanged unless results clear the approval gate.

## Approval bounds

- Approved action: add an internal experiment hook and harness arm selection; run W2/W3 experiments and record JSON results.
- Not approved: changing default flush/compression settings, the public exporter options surface, the Parquet codec or schema, staging representation, or off-gate COPY. Those require a follow-up decision from the evidence.
- Reversible: remove the internal hook and generated arm reports without changing the persisted dataset format.

## Success gate

A candidate is adoptable only if alternating repeated W2/W3 runs show a material reduction (target ≥10% in flush/COPY time or export p95 beyond observed run-to-run noise), with row counts, schema, and zero-failure checks still passing. A candidate that only trades file size for speed must report the size tradeoff and remain ZSTD-compressed Parquet.

## Evidence

Full report: `docs/performance-e4a-copy.md`; raw runs under `artifacts/perf/e4a/`; staging probe output in `artifacts/perf/e4a/staging-probe.txt`.

- W2 paired repeats (3 alternating cycles): default COPY median 15,272 ms. Best setting was `rowgroup10k` at 14,755 ms (−3.4%) but files grew 211% (171,681 → 533,764 bytes); `unordered` and `unordered-level1` were flat. No arm cleared the ≥10% gate.
- W3 paired spot check (2 alternating cycles): default COPY mean 16,524 ms; `rowgroup10k` 17,037 ms and `unordered-level1` 17,161 ms, both slower and larger. All row checks passed with zero failures.
- Staging-isolation probe (80k synthetic points, 3 alternating reps): current `map(attribute_keys, attribute_values)` COPY median 3,351 ms vs pre-materialized MAP staging 752 ms at identical 632,480-byte output. `DuckDBAppender` cannot write MAP directly, so direct-MAP ingestion requires an Arrow or equivalent staging prototype; no production staging representation or off-gate COPY was changed.
- `dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -f net11.0 -c Release`: 72 passed, 0 failed after the experiment hook and arms were added.

## Status

The COPY-settings arms are rejected for adoption. Production defaults and public API remain unchanged. Direct-MAP staging or off-gate COPY needs a follow-up approval decision before implementation.
