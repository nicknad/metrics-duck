# DevEx diagnostics scope: review verdicts deferred pending a logger spike

**Date.** 2026-12-31

## Constraints

Exporter diagnostics default to silence: `LoggerFactory` is null by default and falls back to `NullLogger` (`src/MetricsDuck/DuckDbMetricExporter.cs:82`, `DuckDbMetricExporterOptions.cs:127`), while the `MetricsDuck` EventSource covers failures only (`Internal/MetricsDuckDiagnostics.cs`). The `Export` hot path is profiler-sensitive and the lifecycle is Coyote-verified (`docs/design-verification.md`), so new timers/callbacks there are not free. Public API is tracked in `PublicAPI.Shipped.txt`, so new status surface is a deliberate contract change. The `MeterProviderBuilder` registration path constructs the exporter eagerly (`DuckDbMetricExporterExtensions.cs:47`), which constrains how an `ILoggerFactory` could be supplied from DI.

## Assumptions

An `ILoggerFactory` can be wired from the host's DI cleanly (candidate: delegating logger/proxy filled by a hosted service). Falsifier: a spike cannot supply it without a second service provider, construction-order hacks, or a changed public registration API. Unverified. The `Microsoft.AspNetCore.Hosting` meter alone yields the standard `http.server.*` instruments on net10/11, making a framework-meter bundle a substitute for the instrumentation packages. Falsifier: a spike shows missing instruments or enrichment/exemplar hooks users need. Unverified. DuckDB `read_parquet` over mixed `date=` and `date=/hour=` layouts yields NULL `hour` values rather than an error. Falsifier: a probe query errors or infers differently. Unverified.

## Evidence

The sample configures logging but never passes a `LoggerFactory` (`samples/MetricsDuck.Sample/Program.cs:22-25,52-59`) and never calls `GetStatus()` (no matches under `samples/`), so its flush/maintenance failures are invisible today. Zero-data miswiring is real enough that README carries prose warnings for it (`README.md:87,107,111`). Stuck-flush signal already exists internally: `firstStagedAt` (`Internal/DuckDbMetricStore.cs:47,595`), while `Dispose` abandons staged rows after a failed final flush (`DuckDbMetricExporter.cs:493-509`). Relative `DataDirectory` resolution is documented as CWD-based (`DuckDbMetricExporterOptions.cs:15`) but README's snippet anchors to `ContentRootPath` (`README.md:74`) and the sample uses CWD (`Program.cs:12`). A single batch larger than staging caps is permanently rejected (`DuckDbMetricStore.cs:195-213`; `tests/MetricsDuck.Tests/OptionsAndStoreTests.cs:116-118`). The schema marker records only `schema_version` (`Internal/DatasetSchema.cs:111`).

## Decision

We will implement nothing this round and treat the review verdicts as the candidate scope for a future change: Tier 1 (DI logger pending spike, lazy idle check on the empty-`Export` path, stuck-staging-age warning, startup config echo, EventCounters) is the only approved-for-design subset; Tier 2 items (capacity-percent warnings, dataset/fragment snapshot warnings, overflow-rate warnings, health check, framework-meter bundle, layout fingerprint, config binding) are parked; Tier 3 items (ContentRoot re-anchoring of relative paths, default temporality flip to Delta, hard cross-field option throws beyond today's relations) are rejected. This rules out spending API surface or lifecycle risk on items without a verified failure they uniquely prevent.

## Consequences

No code, docs, or API changes ship from this review. The logger question stays open and must be settled by a spike before Tier 1 is estimated or scheduled; if the spike fails, Tier 1 falls back to documenting manual `LoggerFactory` wiring plus the config echo. Review trigger: the logger spike runs, or a zero-data/silent-failure support report recurs. Approval bound: the owner chose "review only, decide later" on 2026-12-31; implementation requires a new checkpoint bound to the spike outcome.
