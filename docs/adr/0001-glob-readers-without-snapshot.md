# Readers glob the Parquet dataset directly rather than reading a committed snapshot

A separate visualization process must query the dataset while the exporter is writing, without sharing a lock or a `.duckdb` file with the writer. Readers therefore discover files by globbing `*.parquet` with Hive partitioning and never consult a manifest, snapshot pointer, or catalog. The writer keeps in-progress files out of that glob by name (hidden temp files and `.trash` retirement), which keeps readers coordination-free at the cost of snapshot isolation.

## Considered Options

- **Committed snapshot / manifest pointer:** the writer atomically publishes a versioned file list that readers open once. Rejected because it adds metadata lifecycle, cleanup, and reader retry-on-publish coordination that the project deliberately avoids.
- **Shared `.duckdb` file:** rejected because DuckDB file-lock contention between the exporter and visualization process is the problem this design exists to avoid.

## Consequences

- A reader query is not a snapshot: during a multi-partition flush it can see some new fragments and not others, and during compaction retirement it can briefly see fewer fragments. It never sees duplicates because retired and temporary files are hidden from the glob.
- Retention can remove a date partition while a long-running query is still reading the dataset.
- Query cost grows with fragment count until compaction reduces it; readers must use `*.parquet` globs and must not read dot-prefixed files or `.trash` directories.
- If a consistent point-in-time view is later required, adding a manifest/snapshot pointer is a new architectural decision rather than a local change.
