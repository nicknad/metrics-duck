# Staging lives in memory with no write-ahead log

The exporter buffers materialized metric rows in a private in-memory DuckDB database before flushing them to immutable Parquet fragments, and needs that buffer to be bounded and free of an on-disk database to lock or recover. Staging intentionally has no WAL or disk spool: accepted rows become durable only when a flush publishes them as Parquet files, and process shutdown flushes pending rows on a best-effort basis. This accepts a bounded loss window on a hard crash in exchange for simpler staging and no extra persistent state.

## Considered Options

- **File-backed staging database or WAL/spool:** would recover staged rows after a process crash, but adds on-disk file lifecycle, recovery, locking, and cleanup alongside the published dataset. Rejected because metrics are best-effort telemetry and the loss window is bounded by flush thresholds.
- **Let staging grow without bound until a flush succeeds:** rejected in favor of `MaxStagedRows`/`MaxStagedBytes` and backpressure, which reject incoming batches with `ExportResult.Failure` instead of growing memory without limit.

## Consequences

- A hard process crash loses rows staged since the last successful flush, bounded by `FlushAge` and the flush thresholds; `ForceFlush`, graceful shutdown, and `Dispose` attempt to flush pending rows first.
- If the final flush during `Dispose` fails, the terminal policy abandons the remaining staged rows, reports them, and releases the store; there is no replay path on the next start.
- Lifecycle and maintenance verification cover process interleavings and rollback, not restart recovery of staged data.
- If losing the staged window becomes unacceptable, adding a WAL or spool with replay and truncation-after-flush is a new decision.
