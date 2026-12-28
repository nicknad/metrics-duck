# E4a: COPY tuning and staging probe

Date: 2026-12-23. Same environment as the E0 baseline: Windows 10.0.26300, .NET 11.0.1, 16 logical processors, workstation GC. Raw runs are under `artifacts/perf/e4a/`.

## Question

E0 showed COPY was 43% of W1 and 72–74% of W2/W3 export time. E4a asks whether DuckDB COPY settings that keep the ZSTD Parquet contract reduce that cost on W2/W3, and if not, whether staging representation or the map conversion inside COPY is the next lever.

The experiment-only hook is `DuckDbCopyExperimentOptions` on the internal options snapshot. Production defaults, public API, schema, and Parquet codec are unchanged.

## W2 paired repeats (3 alternating cycles)

Four arms, 12 process runs, row-threshold flushes enabled; each arm alternates forward/reverse order by cycle. All runs passed row-count checks with zero failure events.

| Arm | COPY median (range) | Export total median | `ProviderForceFlush` p95 median | File bytes |
|---|---:|---:|---:|---:|
| default | 15,272 ms (15,170–15,466) | 20,184 ms | 7,639 ms | 171,681 |
| `rowgroup10k` | 14,755 ms (14,687–15,337), **−3.4%** | 19,602 ms | 7,492 ms | 533,764 (**+211%**) |
| `unordered` (`preserve_insertion_order=false`) | 15,347 ms (14,792–15,412), +0.5% | 20,178 ms | 7,866 ms | 174,756 (+1.8%) |
| `unordered-level1` | 15,271 ms (15,201–15,548), −0.0% | 20,305 ms | 7,722 ms | 190,133 (+10.7%) |

No arm cleared the ≥10% gate. `rowgroup10k` saved ~0.5 s of COPY while multiplying output size over 3×, and its W2 gain did not appear on W3.

## W3 paired spot check (2 alternating cycles)

W3 includes `AlwaysOn` exemplars and four flushes across points/histograms/exemplars (12 files).

| Arm | COPY mean of 2 (range) | Export total mean | p95 mean | File bytes mean |
|---|---:|---:|---:|---:|
| default | 16,524 ms (16,030–17,019) | 22,179 ms | 5,077 ms | 615 KB |
| `rowgroup10k` | 17,037 ms (17,003–17,071), +3.1% | 22,766 ms | 5,154 ms | 795 KB (+29%) |
| `unordered-level1` | 17,161 ms (17,101–17,220), +3.9% | 22,885 ms | 5,401 ms | 825 KB (+34%) |

W3 showed no COPY setting improvement. All runs passed row checks with zero failures.

## Single-run screening (W2)

All remaining settings were screened once on W2 before selecting the paired set. Host drift made individual single runs unsuitable for claims, but the screen showed no large winner and confirmed that explicit `COMPRESSION_LEVEL 3` produces byte-identical output to the default (~171.7 KB).

| Arm | Export total | COPY total | File bytes |
|---|---:|---:|---:|
| `level3` | 20,496 ms | 16,046 ms | 171,681 |
| `rowgroup10k` | 20,544 ms | 15,425 ms | 533,765 |
| `threads8` | 21,174 ms | 16,044 ms | 171,676 |
| `unordered` | 22,117 ms | 16,467 ms | 174,256 |
| `level5` | 22,313 ms | 17,219 ms | 167,381 |
| `default` | 22,477 ms | 17,247 ms | 171,689 |
| `rowgroup100k` | 22,815 ms | 17,727 ms | 171,686 |
| `threads1` | 23,124 ms | 18,195 ms | 171,686 |
| `level1` | 23,769 ms | 18,194 ms | 185,855 |
| `threads4` | 23,991 ms | 18,774 ms | 171,681 |

## Staging-isolation probe

Because writer settings did not move the needle, a direct DuckDB probe isolated `map(attribute_keys, attribute_values)` from the Parquet writer. It used the same 80k-point shape with 8 attributes and 4 resource attributes; timings are in `artifacts/perf/e4a/staging-probe.txt` (3 alternating reps).

| COPY projection | COPY timings | Median | File bytes |
|---|---:|---:|---:|
| current: `map(attribute_keys, attribute_values)` per row | 3,250 / 3,439 / 3,351 ms | **3,351 ms** | 632,480 |
| pre-materialized MAP staging columns | 1,262 / 752 / 613 ms | **752 ms** | 632,480 |
| raw arrays (schema not final) | 734 / 779 / 589 ms | **734 ms** | 632,558 |
| no attributes (bound) | 126 / 139 / 108 ms | **126 ms** | 218,483 |

`map()` conversion accounts for roughly **2.6 s of the 3.35 s COPY** in the synthetic points case; selecting pre-materialized MAP columns is roughly **4.5× faster** at the same output size. This is a probe, not a full store benchmark. DuckDB.NET's normal `DuckDBAppender` cannot write MAP chunks (`NotImplementedException: Writing Map to data chunk is not yet supported`), so exercising direct MAP staging in the real exporter requires an Arrow appender or another MAP-capable ingest path. That is a code-shape change and was not implemented under E4a's approval bounds.

## Verdict

- **Rejected for adoption:** `threads`, `preserve_insertion_order`, `ROW_GROUP_SIZE`, and ZSTD `COMPRESSION_LEVEL` settings. No setting cleared the ≥10% gate; the small apparent row-group gain costs >3× file size and does not hold on W3.
- **Root cause found:** per-row `map()` conversion in the COPY projection, not Parquet writer settings.
- **Next lever:** direct MAP staging (Arrow appender prototype or equivalent) or off-gate/double-buffered COPY. Direct MAP staging targets the identified 2.6 s conversion; off-gate COPY would hide the latency from `Export` but would not reduce COPY CPU. The Arrow MAP prototype was subsequently measured in [`performance-e4b-arrow-map.md`](performance-e4b-arrow-map.md): COPY fell ~6×, but Arrow batch construction offset the gain in total export time.
- **No production defaults changed:** all new behavior is behind the internal experiment-only option and `--arm` harness flag.
