# Design verification summary

During development of MetricsDuck 0.1.0, concurrency- and storage-critical paths were checked with model checking and systematic concurrency testing in addition to the xUnit behavioral suite. The formal models and private test harnesses are maintained outside this public repository; this document summarizes their scope and outcomes.

## TLA+ models

- **Flush publication transaction:** modeled staging flush, file publication, rollback/salvage cleanup, explicit faulted-store behavior, and terminal disposal abandonment. TLC explored the bounded configurations exhaustively; all nine invariants held after fixes, including no duplicate committed rows, no lost accepted rows, timeout leaving staging intact, and faulted/disposed states preventing republication.
- **Compaction, recovery, retention, and reader visibility:** modeled compaction source retirement/publication, interrupted-compaction recovery, retention deletion, and concurrent reader snapshots. All six invariants held, including no source/replacement overlap for readers, hidden files never becoming Parquet inputs, and previously compacted outputs not being recompacted.
- **Appender buffers versus staging counters:** modeled transactional per-batch appender append/close/commit/rollback and pending-row accounting. All seven invariants held in both the primary model and the close-failure isolation configuration, including counters/tallies matching committed staging rows and faulted stores preventing further publication.

## Coyote systematic concurrency testing

- **Exporter lifecycle, finalization, and timeouts:** exercised concurrent export, force-flush, shutdown, disposal, maintenance stop, timeout retry, and the one-shot `BaseExporter<T>.Shutdown` contract. Eight scenarios were verified within 100 controlled schedules each, including exactly-once publication of accepted batches.
- **Maintenance loop lifecycle:** exercised loop start/stop/wait/dispose idempotency, cancellation and partial cancellation, concurrent startup cleanup with stop requests, and maintenance task/CTS cleanup. Seven rewritten-production scenarios plus a timeout-retry scenario were verified within 100 controlled schedules each.

## Spin models

- **Lock/gate ordering and bounded waits:** three models checked lock ordering, deadlock freedom, bounded timeout behavior, loop stop, finalized-store release, and closure of export acceptance during the failed-dispose terminal-policy race. All models verified after fixes.
- **DuckDB command cancellation protocol:** modeled command registration, execution, interruption, and post-execution cancellation checks for one connection with serialized commands. The model verified that cancellation races surface `OperationCanceledException`, do not interrupt a later command, and preserve connection reuse.

## Lean 4 pure-state invariants

Fourteen theorems were proved in Lean 4 covering:

- explicit and exponential histogram materialization (zero-count skipping, finite-bound handling, trailing `+Inf` bucket counts, exponential zero bucket and positive counts),
- compaction candidate filtering and greedy group bounds,
- retention cutoff filtering,
- byte-estimate, capacity, and staging-reset invariants.

## Scope notes

Model checking establishes properties within each model's stated bounds and assumptions, not the entire implementation. Native DuckDB behavior, operating-system scheduling, wall-clock timing, process crashes, and multi-process access remain bounded by the documented single-writer lock, timeout retry policy, and compaction recovery behavior. Ongoing behavioral coverage lives in `tests/MetricsDuck.Tests`.
