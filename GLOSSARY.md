# MetricsDuck

MetricsDuck is a single-writer OpenTelemetry metrics store whose published data is a set of immutable, time-partitioned Parquet tables that readers query without coordinating with the writer.

## Language

### Metrics and export

**Metric point**:
A single timestamped numeric value for one metric and attribute set, such as a counter reading or gauge sample.
_Avoid_: Sample, datum, record.

**Histogram point**:
A timestamped distribution for one metric and attribute set, carrying count, sum, optional min/max, and either explicit or exponential buckets.
_Avoid_: Bucket row, histogram sample.

**Exemplar**:
A sampled measurement linked to the trace and span active when it was recorded.
_Avoid_: Example, trace sample.

**Temporality**:
Whether an additive **Metric point** or **Histogram point** reports a total since its start time (Cumulative) or only the change for one interval (Delta).
_Avoid_: Aggregation mode, interval type.

**Cardinality overflow**:
A rolled-up **Metric point** or **Histogram point** that aggregates measurements whose attribute combinations exceeded an instrument's cardinality limit.
_Avoid_: Overflow tag, dropped series.

**Normalized attributes**:
The canonical string-map form of measurement tags and resource attributes stored with a **Metric point**, **Histogram point**, or **Exemplar**.
_Avoid_: Raw tags, attribute bag.

**Export**:
One OpenTelemetry callback that materializes a batch of points, appends them to **Staging** atomically, and triggers a **Flush** when a threshold is met.
_Avoid_: Flush, ingest, write.

**Backpressure**:
Rejection of an incoming batch during an **Export** because accepting it would exceed the **Staging** bounds even after a flush attempt.
_Avoid_: Throttling, overload shedding.

### Dataset and publication

**Data directory**:
The root directory that holds one **Dataset**, together with its schema marker and writer lock.
_Avoid_: Database, warehouse, store path.

**Dataset**:
The complete set of published Parquet tables and metadata under one **Data directory**.
_Avoid_: Database, warehouse.

**Partition**:
All rows belonging to one table, UTC date, and optional UTC hour.
_Avoid_: Shard, bucket.

**Fragment**:
An immutable published Parquet file that holds rows of one **Partition**.
_Avoid_: Segment, block, shard, file.

**Flush fragment**:
A **Fragment** written from **Staging** by a **Flush**.
_Avoid_: Raw fragment, part file.

**Compacted fragment**:
A **Fragment** produced by **Compaction**; it is not a candidate for later **Compaction**.
_Avoid_: Merged file, rewritten fragment.

**Staging**:
The in-memory set of rows accepted from **Exports** and not yet published by a **Flush**.
_Avoid_: Buffer, queue, cache, WAL.

**Flush**:
The operation that writes all rows in **Staging** as new **Flush fragments**, publishes them, and empties **Staging**.
_Avoid_: Export, checkpoint, commit.

**Publication**:
The step that makes newly written **Fragments** visible under their final names to readers.
_Avoid_: Commit, checkpoint.

**Writer lock**:
The exclusive hold on a **Data directory** that permits at most one writer; the accompanying metadata file only records the holder's identity.
_Avoid_: Lock file (for the lock itself), mutex, lease.

**Schema version**:
The integer that identifies which **Schema contract** a **Dataset** conforms to.
_Avoid_: Format version, generator version.

**Schema contract**:
The fixed set of table names, column names, and partition column names that a **Schema version** guarantees to readers.
_Avoid_: Schema (unqualified), layout, spec.

### Maintenance

**Maintenance pass**:
One serialized run of **Retention**, **Orphan recovery**, and **Compaction** over a **Dataset**.
_Avoid_: Cleanup, GC, vacuum.

**Compaction**:
Rewriting two or more eligible **Flush fragments** in a **Partition** into one **Compacted fragment** and retiring the sources.
_Avoid_: Merge, vacuum, rewrite.

**Retirement**:
Moving source **Fragments** into hidden storage so they are no longer visible to readers while a **Compacted fragment** replaces them.
_Avoid_: Delete, drop, archive.

**Orphan recovery**:
The part of a **Maintenance pass** that removes unpublished temporary files and either restores retired **Fragments** or discards them when their **Compacted fragment** was published.
_Avoid_: Repair, rollback.

**Retention**:
Deleting whole expired date **Partitions** from the **Dataset**.
_Avoid_: Cleanup, vacuum, TTL, expiry.

**Salvage**:
The rollback of an incomplete **Flush** after some **Flush fragments** were already published, abandoning staged rows whose published fragment cannot be removed.
_Avoid_: Rollback (reserved for **Staging** transactions), recovery.

### Lifecycle

**Faulted store**:
A **Staging** state entered when rollback or **Salvage** cleanup fails; all further staging and flushing is refused with the original fault.
_Avoid_: Poisoned, broken, dead.

**Finalization**:
The one-time terminal transition that closes staging acceptance, attempts the final **Flush**, and releases the store.
_Avoid_: Shutdown, close, disposal.

**Terminal policy**:
The rule that a failed final **Flush** during disposal abandons the remaining **Staging** rows, reports the failure, and still releases the store.
_Avoid_: Fail-safe, cleanup.
