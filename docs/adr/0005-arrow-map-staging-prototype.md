# Prototype direct-MAP Arrow staging before changing defaults

E4a isolated the dominant COPY cost to the per-row `map(attribute_keys, attribute_values)` conversion: a synthetic probe dropped COPY from 3.35 s to 0.75 s when selecting pre-materialized MAP columns, at identical output size. DuckDB.NET's normal `DuckDBAppender` cannot write MAP values, so the prototype needs a different ingest path.

## Decision

Add an experiment-only internal option that stages attribute columns as `MAP(VARCHAR, VARCHAR)` and appends batches through `DuckDBArrowAppender`. Keep the existing array staging path as the production default and validate the Arrow path on W2/W3 with alternating runs, row-count checks, and schema/query checks.

## Approval bounds

- Approved action: internal experiment-only Arrow staging option, Arrow record-batch construction for points/histograms/exemplars, and W2/W3 measurements.
- Not approved: making Arrow staging the default, changing the public options surface, or changing the persisted Parquet schema or compression contract.
- Reversible: the prototype stays behind the internal option until a measurement clears the adoption gate and a follow-up decision explicitly promotes it.

## Success gate

Promote only if alternating W2/W3 runs reduce COPY/export time by at least 10% beyond observed noise while keeping row counts exact, zero failure events, the same Parquet schema/query contract, and ZSTD output. Report ingestion allocation/CPU and memory tradeoffs alongside the speed result.

## Evidence

Full report: `docs/performance-e4b-arrow-map.md`; raw paired runs under `artifacts/perf/e4b/`.

- W2 paired (3 alternating cycles): COPY 15,152 → 2,298 ms (−84.8%, 6.6× faster), but append 3,962 → 17,378 ms (+339%); export total 19,688 → 19,878 ms (+1.0%); allocated bytes 116.3 → 429.6 MB (+270%); CPU +8.3%.
- W3 paired (3 alternating cycles): COPY 15,631 → 2,583 ms (−83.5%, 6.1× faster), but append 4,074 → 17,001 ms (+317%); export total 20,926 → 20,585 ms (−1.6%); allocated bytes 185.8 → 560.9 MB (+202%); CPU +2.3%.
- Correctness: row counts exact and zero failure events in all runs; W2 points/histograms schema matched default (`artifacts/perf/e4b/schema-compare-w2.txt`); W1 points schema matched (`schema-compare.txt`); reader aggregate query succeeded for every run.
- `dotnet test ... -f net11.0 -c Release`: 72 passed, 0 failed after the prototype.

## Status

The prototype achieved the COPY target but missed the adoption gate on total export time and regressed allocation/CPU. `UseArrowMapStaging` stays internal and off; no defaults changed. Further work would need to reduce Arrow batch-building cost before the same gate can pass.
