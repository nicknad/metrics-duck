# Profile the export path before tuning or changing concurrency

The `otel-sqlite` performance review found that its wins came from measurement first and named limiters, not from porting mechanisms across architectures. `metrics-duck` has no benchmark harness and no stage-level performance data, so adopting flush thresholds, prepared-row changes, or off-gate publication now would rest on guesses from a different pipeline.

## Decision

Add a release-mode `MetricsDuck.Perf` harness and a disabled-by-default internal profiling sink around the existing export, staging, flush, and maintenance boundaries. Capture a baseline stage split for the W1–W3 workloads before changing thresholds, allocation behavior, or locking.

## Approval bounds

- Approved action: benchmark/profile harness and internal timing hooks only.
- Not approved by this decision: changing default options, altering staging/publication semantics, or implementing the E1–E5 optimization experiments.
- Reversible: the harness, profiling hooks, and generated result artifacts can be removed without changing the persisted dataset schema.

## Consequences

- Every production stage has a cheap disabled check when no profiler is attached; tests and normal exports keep their existing behavior.
- Baseline results live in `artifacts/perf/` and are inputs to the next experiment choice; no performance claim is made without those observations.
- A follow-up experiment is chosen only after the baseline identifies the limiter, or after it shows that instrumentation/measurement must be refined first.

## Evidence

- Baseline summary and methodology: `docs/performance-baseline.md`.
- Raw single-run reports on 2026-12-23: `artifacts/perf/baseline-w1.json`, `baseline-w2.json`, `baseline-w3.json`.
- `dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -f net11.0 -c Release`: 72 passed, 0 failed after adding the disabled-by-default hooks.
- Baseline finding: flush COPY is 43% of W1 and 72–74% of W2/W3 export total; append is second (21–48%); materialization is 2–6%; measured store-gate wait is effectively zero because the harness is single-producer. The E0 limiter is the synchronous flush/COPY path.

