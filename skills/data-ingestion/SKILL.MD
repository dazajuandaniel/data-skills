---
name: data-ingestion
description: >
  Best practices for production-grade data ingestion into the bronze layer of a medallion
  lakehouse. Covers loading strategy selection (full load vs incremental vs CDC),
  idempotency patterns, append-only design, schema drift, replayability, backfilling,
  readiness markers and event-driven triggers, dead-letter handling, deduplication,
  late data integration, cross-environment replication, and compaction. Primary stack is
  Apache Iceberg + PySpark, but the principles generalize. Use this skill whenever the
  user designs or codes anything related to raw data capture or bronze tables — even a
  single aspect like "how do I avoid duplicates", "how should I partition my bronze
  table", "when should my pipeline trigger", or "what do I do with records that fail to
  parse or arrive late."
---

# Data Ingestion Skill

This skill guides architectural and coding decisions for **bronze-layer data ingestion**
using Apache Iceberg and PySpark. It does not cover silver or gold layer transformations.
Pattern names and decision frameworks are adapted from *Data Engineering Design Patterns*
(Bartosz Konieczny, O'Reilly, 2025), recast for the Iceberg + PySpark bronze context.

## How to use this skill

Read the relevant sections before writing any code or making architecture recommendations.
When the user's request is ambiguous — e.g., they haven't specified source type, write
frequency, or deduplication requirements — **ask clarifying questions before producing
code**. A list of the most important questions is at the bottom of this document.

For deeper guidance on unprocessable records, deduplication, and late data, read
`references/error-management.md` (in this skill's folder) when the user's task involves
parse failures, duplicates, watermarks, or late/backfilled partitions.

---

## Core principle: bronze is raw and immutable

The bronze layer has one job: **capture what the source said, exactly as it said it**.

- Store data **as-is** from the source. No renaming columns, no casting types, no applying business logic.
- Use **append-only writes**. Every new batch produces new files. Existing files are never modified.
- Every record must include metadata columns added at ingest time (see below). These are the only additions permitted.
- Invalid, duplicate, and malformed records **must be retained**, not discarded. Downstream layers handle quality.

**Why this matters:** Source systems rarely offer full historical replay. Bronze is your
permanent, queryable audit log. If you transform or filter at bronze, you permanently lose
the ability to re-derive history with corrected logic.

### Mandatory metadata columns

Every bronze table must include these columns. They are added by the pipeline, not sourced from the system:

```python
from pyspark.sql.functions import current_timestamp, input_file_name, lit

df = (
    raw_df
    .withColumn("_ingested_at", current_timestamp())   # When the record was written to bronze
    .withColumn("_source_file", input_file_name())      # Origin file or topic offset
    .withColumn("_batch_id", lit(batch_id))             # Logical run identifier
    .withColumn("_source_system", lit("system_name"))   # Source system label
)
```

---

## Choosing a loading strategy

Before designing tables or writes, decide *how* data will be acquired from the source.
Three named patterns cover nearly every bronze ingestion scenario.

### Decision framework

```
Can you detect what changed since the last run?
├── NO (no updated_at, no sequence column, no partitions)
│   └── FULL LOAD — re-ingest the complete dataset each run.
│       Only sane for small / slowly-changing datasets (reference data,
│       dimension feeds < a few GB). Growing datasets will eventually
│       outgrow static compute — plan for auto-scaling or switch strategy.
│
├── YES, via a delta column or time partitions
│   └── INCREMENTAL LOAD — ingest only the new slice each run.
│       ├── Partition-based: source is already time-partitioned → ingest
│       │   the partition implied by the execution date. Simplest and
│       │   safest; combine with a readiness check (see Data Readiness).
│       └── Delta-column-based: filter on ingestion/updated timestamp or
│           sequence number → requires persisting a watermark (Pattern 1
│           in Idempotency patterns below).
│
└── YES, and you need low latency (seconds) or hard-delete capture
    └── CHANGE DATA CAPTURE — stream the database commit log
        (Debezium → Kafka → bronze). See "CDC ingestion at bronze".
```

### Consequences to design for

**Full load + consistency.** Never drop-and-insert in place: readers running mid-load see
partial or empty data. With Iceberg this is solved for free — `overwritePartitions()` or
`CREATE OR REPLACE TABLE` are atomic commits, and time travel preserves the previous
version for rollback. On stores without transactions, write to a versioned physical table
and atomically repoint a view (a "single data exposition" abstraction).

**Delta column choice.** Prefer an *ingestion/append* timestamp or a monotonic sequence
number over the *event* timestamp. Event time is mutable from the pipeline's perspective:
late events for already-processed event times will be silently skipped.

**Hard deletes.** A delta-column incremental load can never observe a physical DELETE —
the row simply vanishes from the source, and your copy keeps it forever. Options, in
order of preference: (1) have the producer use soft deletes (`is_deleted` flag via
UPDATE), (2) switch to CDC, which captures delete operations from the commit log,
(3) periodic full-load reconciliation.

**Bounded ingestion windows.** Always filter the delta column with *both* bounds
(`BETWEEN last_wm AND run_upper_bound`), not just a lower bound. Open-ended filters turn
a backfill into an accidental full load (the replayed old run picks up months of newer
data), blow up compute, and break run-level reproducibility. Bounded windows also allow
safe concurrent backfill runs.

---

## Iceberg table setup for bronze

### Table creation template

```python
spark.sql("""
    CREATE TABLE IF NOT EXISTS catalog.bronze.events (
        -- source columns go here, use flexible types
        event_id     BIGINT,
        event_type   STRING,
        user_id      BIGINT,
        payload      STRING,       -- keep complex fields as STRING/VARIANT at bronze
        event_ts     TIMESTAMP,
        -- metadata columns
        _ingested_at  TIMESTAMP,
        _source_file  STRING,
        _batch_id     STRING,
        _source_system STRING
    ) USING iceberg
    PARTITIONED BY (days(event_ts))
    TBLPROPERTIES (
        'format-version'                          = '2',
        'write.format.default'                    = 'parquet',
        'write.parquet.compression-codec'         = 'zstd',
        'write.target-file-size-bytes'            = '536870912',    -- 512 MB
        'write.distribution-mode'                 = 'hash',
        'write.metadata.delete-after-commit.enabled' = 'true',
        'write.metadata.previous-versions-max'   = '10',
        'write.spark.accept-any-schema'           = 'true'
    )
""")
```

### Key property decisions

| Property | Recommended value | Rationale |
|---|---|---|
| `format-version` | `2` | Required for row-level operations and sequence numbers |
| `compression-codec` | `zstd` | Best compression/speed ratio for columnar data |
| `target-file-size-bytes` | `512MB` (batch) / `128MB` (streaming) | Prevents small file accumulation |
| `write.distribution-mode` | `hash` | Pre-shuffles data by partition key before writing, prevents N×M small files in batch |
| `accept-any-schema` | `true` | Required for schema evolution without pipeline failure |

### Partitioning strategy

Use **hidden partitioning** — query using source column values, Iceberg handles the rest.

```sql
PARTITIONED BY (days(event_ts))          -- most common for bronze
PARTITIONED BY (hours(event_ts))         -- high-volume streaming (>100 GB/day)
PARTITIONED BY (months(event_ts))        -- low-volume sources (<1 GB/day)
PARTITIONED BY (days(event_ts), identity(source_region))  -- multi-dimension
```

**Decision rule:**

| Daily volume | Recommended granularity |
|---|---|
| < 1 GB | `months(ts)` |
| 1–100 GB | `days(ts)` ← sweet spot |
| > 100 GB | `hours(ts)` |

Target **100 MB–1 GB per partition file set**. Over-partitioning is the most common
mistake — too many small partitions degrade query planning performance.

**Event time vs ingestion time as the partition column.** Partitioning by *event* time
gives consumers natural query semantics but means late-arriving events mutate
already-"closed" partitions — you inherit the late data problem (see
`references/error-management.md`). Partitioning by *ingestion/processing* time makes
every partition immutable once written (a run only ever touches its own partition), but
it doesn't eliminate late data — it shifts the problem to downstream consumers who care
about event time. Choose deliberately and document it; for bronze, ingestion-time
partitioning plus an indexed event-time column is often the most operationally robust.

**Cardinality and skew.** Only partition on low-cardinality attributes (dates, regions).
Partitioning by user ID, device ID, or other high-cardinality keys creates millions of
tiny partitions — that's what the small files problem looks like at the metadata level.
For high-cardinality access patterns use Iceberg sort orders or bucketing transforms
(`bucket(N, col)`) instead. Also watch for skewed partitions (one giant region/day):
they dominate job runtime in micro-batch processing.

---

## Write modes for bronze ingestion

**Bronze always uses append.** Never MERGE, UPDATE, or DELETE source records at bronze.

```python
# Preferred: DataFrameWriterV2
df.writeTo("catalog.bronze.events").append()

# Alternative: legacy API
df.write.format("iceberg").mode("append").save("catalog.bronze.events")

# SQL
spark.sql("INSERT INTO catalog.bronze.events SELECT ...")
```

For **streaming ingestion**, enable `fanout-enabled` to avoid requiring pre-sorted data:

```python
df.writeStream \
    .format("iceberg") \
    .outputMode("append") \
    .option("checkpointLocation", "s3://checkpoints/bronze_events") \
    .option("fanout-enabled", "true") \
    .trigger(processingTime="60 seconds") \
    .toTable("catalog.bronze.events")
```

> **Note:** `fanout-enabled` is for streaming only. Batch jobs should use
> `write.distribution-mode=hash` at the table level to avoid small files.

---

## Idempotency patterns

An idempotent pipeline produces **identical results** regardless of how many times it
runs with the same input. This is non-negotiable for production systems — retries,
backfills, and reprocessing are inevitable.

**The idempotency test:** Run the pipeline twice with the same input. The target table
must be byte-for-byte identical both times.

### Pattern 1: Checkpoint-based watermarking

**When to use:** Batch pipelines reading from sources with reliable change indicators
(timestamps, sequence numbers, CDC offsets). The simplest and most reliable approach
when the source supports it.

```python
# Read last successful watermark
last_wm = spark.sql(
    "SELECT max(watermark_value) FROM control.pipeline_watermarks WHERE pipeline_id = 'orders'"
).collect()[0][0]

# Extract only new data
new_data = extract_from_source(since=last_wm)

# Write to bronze
new_data.writeTo("catalog.bronze.orders").append()

# Commit watermark only after successful write
new_wm = new_data.agg({"updated_at": "max"}).collect()[0][0]
spark.sql(f"""
    INSERT INTO control.pipeline_watermarks
    VALUES ('orders', '{new_wm}', current_timestamp())
""")
```

> ⚠️ Always update the watermark **after** the write succeeds, never before.
> A failed write with an advanced watermark will silently skip data on the next run.

### Pattern 2: Dynamic partition overwrite

**When to use:** Batch pipelines where natural partitions (usually date) define a
complete, bounded unit of work. Replaces the full partition on each run. Best for
daily batch jobs where you process one day at a time and idempotency = "same day
always produces same result."

```python
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

# Overwrite only the partitions present in the DataFrame — no other partitions touched
df.writeTo("catalog.bronze.events").overwritePartitions()
```

**Caution:** Dynamic overwrite behavior can be unpredictable after partition spec
evolution (e.g., if you change from `days()` to `hours()`). Use MERGE INTO at the
silver layer instead if spec evolution is expected.

### Pattern 3: Source-keyed deduplication

**When to use:** Pipelines receiving data via at-least-once delivery (Kafka, webhooks,
CDC streams) where duplicates arrive in the same or overlapping batches.

Generate dedup keys from **source data properties** — never from processing-time
artifacts like `current_timestamp()` or auto-increment IDs.

When no natural business key exists (e.g., keying derived entities like sessions), build
the key from **immutable** source attributes. The broker **append time** (Kafka's
timestamp with `LogAppendTime`, Kinesis's approximate arrival timestamp) is immutable;
the **event time is not safe for key generation** — a late event can change the
"first event time" of an entity between runs, producing a different key on retry and
silently breaking idempotency. The same principle applies to file/partition naming:
derive names from the orchestrator's immutable execution time, never from wall-clock
time at run.

```python
from pyspark.sql.functions import sha2, concat_ws, col

df = df.withColumn(
    "_dedup_key",
    sha2(concat_ws("|",
        col("source_id"),
        col("event_date"),
        col("event_type"),
        col("payload_hash")
    ), 256)
)
```

Deduplication at bronze is **optional** and should be conservative. Only deduplicate
within the current micro-batch or processing window. Full cross-batch deduplication
belongs at the silver layer via MERGE.

### Pattern 4: Structured Streaming checkpointing

**When to use:** Always, for streaming pipelines. Spark Structured Streaming provides
built-in exactly-once semantics via checkpoint state. This handles offsets, partial
writes, and restart recovery automatically.

```python
query = df.writeStream \
    .format("iceberg") \
    .option("checkpointLocation", "s3://checkpoints/bronze_events") \
    .trigger(processingTime="60 seconds") \
    .toTable("catalog.bronze.events")
```

> ⚠️ Never change the checkpoint location or schema while a stream is running. Doing so
> loses offset tracking and will cause re-ingestion from the beginning.

### Idempotency pattern decision guide

```
What is the source type?
├── Streaming (Kafka, Kinesis, event hub)
│   └── Use Pattern 4: Streaming checkpoints — built-in, no extra code needed
│
├── File-based (S3, ADLS, GCS) with new files per batch
│   └── Use Pattern 1: Watermark on file arrival time or file name
│
├── Database extract (JDBC, CDC tool like Debezium)
│   ├── Source has updated_at / sequence column → Pattern 1: Watermark
│   └── Source provides full daily snapshot → Pattern 2: Partition overwrite
│
└── API / webhook
    └── Use Pattern 3: Source-keyed dedup (APIs often re-deliver)

Are duplicates possible within a single batch?
├── YES → Add Pattern 3 (dedup key) on top of whichever pattern you chose above
└── NO → Skip dedup, trust the chosen pattern

Is the pipeline scheduled or event-driven?
├── Scheduled (cron/Airflow) → Pattern 1 or 2 depending on source
└── Event-driven (new file arrives) → Pattern 4 if streaming, Pattern 1 if batch trigger
```

### The wider idempotency landscape (for non-Iceberg targets)

The four patterns above are the bronze/Iceberg specializations of a broader family.
Know the rest so you can advise when the target isn't Iceberg:

| Pattern | Idea | When it beats the Iceberg-native approach |
|---|---|---|
| Fast Metadata Cleaner | One physical table per period (e.g., weekly), cleaned via `TRUNCATE`/`DROP` (metadata ops, no data scan), exposed through a union view | Warehouses/RDBMS where `DELETE` on a huge table is too slow; beware platform partition/table quotas and the fact that backfill granularity = table granularity |
| Data Overwrite | Replace data via `INSERT OVERWRITE` / save-mode overwrite | Object stores or engines with no metadata layer; same idea as Pattern 2 |
| Merger / Stateful Merger | `MERGE INTO` keyed on immutable attributes; the stateful variant records each run's table version in a state table so backfills first *restore* to the pre-run version | Silver layer, not bronze. If a user asks for consistent backfills of merged tables, point them to version-restore + state table (Iceberg: `rollback_to_snapshot`) |
| Keyed Idempotency | Idempotent key generation + key-value store overwrite semantics | Writing to Cassandra/DynamoDB-style sinks; key insight folded into Pattern 3 above |
| Transactional Writer | All-or-nothing commit; readers never see partial writes | Iceberg gives you this natively — every write is an atomic snapshot commit |
| Proxy | Write-once immutable datasets + a view/manifest repointed to the latest one | Compliance/WORM requirements; object-store locks + a manifest of current files |

> ⚠️ **Transactional ≠ idempotent.** An Iceberg commit guarantees you never expose a
> partial dataset *within one run*, and a failed run leaves nothing visible. But a
> *replayed* run opens a brand-new transaction and happily appends the same rows again.
> Transactions protect a single execution; idempotency across executions still requires
> Patterns 1–4.

---

## Schema handling at bronze

### Accept schema changes gracefully

Bronze should never fail because the source added a column. Configure the table to
accept schema evolution automatically:

```python
# Enable on the table
spark.sql("ALTER TABLE catalog.bronze.events SET TBLPROPERTIES ('write.spark.accept-any-schema' = 'true')")

# Enable on each write
df.writeTo("catalog.bronze.events") \
    .option("mergeSchema", "true") \
    .append()
```

### Schema drift classification

| Change type | Action at bronze | Risk |
|---|---|---|
| New column added | Accept via `mergeSchema` | None — old rows return null |
| Column removed from source | Keep column in schema (will be null) | None |
| Column renamed | Append as new column; old column goes null | Downstream confusion — document it |
| Type widening (int→long) | Iceberg supports this natively | None |
| Type narrowing (double→int) | Cast manually or use rescued data column | Data loss risk |
| Incompatible type change | Store as STRING, resolve at silver | Safe but deferred |

### Rescued data column

When using Spark with `cloudFiles` or similar, enable a rescued data column so
schema mismatches never drop records:

```python
df = spark.readStream \
    .format("cloudFiles") \
    .option("cloudFiles.schemaEvolutionMode", "rescue") \
    .option("cloudFiles.schemaLocation", "/schemas/events") \
    .load("s3://landing/events/")
# New column: _rescued_data captures mismatched or unexpected fields as JSON
```

---

## CDC ingestion at bronze

**Rule:** Always append raw CDC events at bronze. Never resolve current state at bronze.

```
Source DB → Debezium/CDC tool → Kafka/stream → Bronze (append raw events, all operations)
                                                        ↓
                                              Silver MERGE INTO (resolves current state)
```

Bronze CDC table schema:

```python
spark.sql("""
    CREATE TABLE IF NOT EXISTS catalog.bronze.customers_cdc (
        op          STRING,       -- 'c' create, 'u' update, 'd' delete, 'r' read/snapshot
        ts_ms       BIGINT,       -- source change timestamp (epoch ms)
        before      STRING,       -- JSON before image (null for inserts)
        after       STRING,       -- JSON after image (null for deletes)
        source      STRING,       -- Debezium source metadata JSON
        _ingested_at TIMESTAMP,
        _batch_id   STRING
    ) USING iceberg
    PARTITIONED BY (days(to_timestamp(ts_ms / 1000)))
    TBLPROPERTIES ('format-version' = '2')
""")
```

Streaming CDC ingestion:

```python
def process_cdc_batch(batch_df, batch_id):
    """Append raw CDC events to bronze. No resolution, no merging."""
    enriched = (
        batch_df
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_batch_id", lit(str(batch_id)))
    )
    enriched.writeTo("catalog.bronze.customers_cdc").append()

kafka_stream.writeStream \
    .foreachBatch(process_cdc_batch) \
    .option("checkpointLocation", "s3://checkpoints/cdc_customers") \
    .trigger(processingTime="120 seconds") \
    .start()
```

---

## Data readiness and pipeline triggering

### When can ingestion safely start? (Readiness Marker)

Never ingest a partition or file drop that might still be in flight — partial ingestion
is one of the top causes of silent bad data. Make readiness explicit:

- **Flag file:** the producer writes a marker (`_SUCCESS`, `COMPLETED`) as the *last*
  step after all data files are written. Spark emits `_SUCCESS` automatically for raw
  file formats; orchestrators can add a marker task at the end of the producing DAG.
  Consumers gate on it, e.g. Airflow `FileSensor(filepath=f'{path}/_SUCCESS',
  mode='reschedule')` (use `reschedule` so the sensor doesn't hold a worker slot).
- **Commit-based:** for Iceberg/Delta sources, a new snapshot/commit *is* the readiness
  signal — poll the snapshots metadata table or use incremental reads between snapshots.
- **Convention-based:** for time-partitioned sources, treat partition N as ready once
  partition N+1 exists ("the producer has moved on").

Caveats: none of these are *enforced* — a consumer can still read early, so agree on the
convention explicitly with consumers. And if partitions are event-time based, a "ready"
partition can still receive late data; either declare closed partitions immutable or
define and communicate mutability rules (see `references/error-management.md`).

### Scheduled vs event-driven ingestion (External Trigger)

If data arrives on an unpredictable schedule, don't poll with a frequent cron — react.
The External Trigger pattern: producer emits a notification (e.g., S3 event) → a small
handler (Lambda/Cloud Function) filters relevant events → it triggers the ingestion DAG
or job via the orchestrator API.

Rules of thumb:
- Prefer **push** (notification invokes the handler) over **pull** (a long-running poller
  that mostly finds nothing).
- Set the DAG's schedule to `None` and allow adequate `max_active_runs` for bursts.
- **Enrich the trigger payload** with the triggering event, file/object key, handler
  name+version, and a deterministic run ID. A bare "ping" trigger leaves you unable to
  debug why a run happened or what it was supposed to process — and the run ID derived
  from the event makes retriggering idempotent.
- **Design the trigger for failure**: events are the only record that work was needed.
  Configure failure destinations / a dead-letter queue for the handler so a failed
  invocation never silently drops an ingestion.

---

## Handling bad, duplicate, and late records

Bronze keeps everything, but "keep everything" needs machinery. Read
`references/error-management.md` for full patterns and code. Summary of the rules:

- **Unprocessable records → Dead-Letter, not job failure and not silent drop.** Route
  parse/processing failures to a dedicated bronze dead-letter table with error metadata,
  keep the main pipeline running, monitor the dead-letter write *rate* and alert/stop
  when it spikes (a 90% dead-letter rate is an outage, not noise).
- **Duplicates → Windowed Deduplicator.** Exact-once delivery is rare; dedup within a
  bounded scope (current batch, or a watermark-bounded window in streaming). Cross-batch
  dedup belongs at silver.
- **Late data → detect, then deliberately integrate.** Use watermarks to classify
  lateness; reprocess affected partitions with a static lookback window (simple, bounded)
  or a dynamic integrator driven by Iceberg's `partitions` metadata (`last_updated_at`).
  Late data replays cause **snowball backfills** downstream — always notify consumers.

---

## Replicating data across environments

Sometimes "ingestion" means copying a dataset between environments (prod → staging) or
regions, preserving it exactly. Two patterns:

**Passthrough Replicator** — copy as-is, with the simplest tool available:
- Prefer infrastructure-level replication (S3 bucket replication policies, Kafka
  MirrorMaker) or native copy commands (`aws s3 sync`) over custom code.
- If code is unavoidable, do **not** parse the data: read JSON/CSV with the raw *text*
  API and write lines unchanged. Going through a schema-aware reader silently rewrites
  timestamps, rounds floats, and reorders fields.
- Preserve the metadata that makes the copy usable: for a table format, the transaction
  log, not just the parquet files; for Kafka, keys, headers, and intra-partition order
  (`sortWithinPartitions('offset')` in a foreachBatch writer).
- Replicate with **push from the owning environment** so prod controls frequency and
  throughput and a buggy job can't destabilize prod from outside.

**Transformation Replicator** — when the dataset contains PII or other attributes that
must not leave the source environment, insert a minimal transform between read and
write: drop columns (`SELECT * EXCEPT (...)` / `df.drop(...)`), or mask/anonymize fields
that downstream tests still need. Keep the transform as thin as possible, and drive the
sensitive-field list from a data catalog or data contract tags rather than a hardcoded
list — PII classifications change over time and a stale hardcoded list is a compliance
incident waiting to happen.

---

## Replayability and backfilling

### Design every pipeline for replay

```python
def ingest_bronze(source_path: str, start_date: str, end_date: str, batch_id: str):
    """
    Replayable ingestion pipeline.
    - Parameterized date range (never hardcode 'today')
    - Idempotent: safe to re-run with same parameters
    - Metadata columns for lineage
    """
    df = spark.read.parquet(source_path) \
        .filter(f"event_date >= '{start_date}' AND event_date <= '{end_date}'")

    enriched = (
        df
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", input_file_name())
        .withColumn("_batch_id", lit(batch_id))
        .withColumn("_source_system", lit("source_name"))
    )

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    enriched.writeTo("catalog.bronze.events").overwritePartitions()
```

### Iceberg time travel for replay

```python
# Read bronze as it existed at a specific point in time
df = spark.read.format("iceberg") \
    .option("as-of-timestamp", "1704067200000") \
    .load("catalog.bronze.events")

# Incremental read: only rows added between two snapshots
df = spark.read.format("iceberg") \
    .option("start-snapshot-id", last_processed_snapshot_id) \
    .option("end-snapshot-id", current_snapshot_id) \
    .load("catalog.bronze.events")

# Inspect snapshot history
spark.sql("SELECT * FROM catalog.bronze.events.snapshots ORDER BY committed_at DESC")
```

### Backfill strategy decision

| Scenario | Strategy |
|---|---|
| Reprocessing a bounded date range | Dynamic partition overwrite on affected partitions |
| Full table reload (small/medium table) | `CREATE OR REPLACE TABLE ... AS SELECT` |
| Patching specific records | MERGE INTO with `WHERE date_partition BETWEEN x AND y` |
| Adding a new bronze table from existing source | Batch partition-by-partition using the replay pipeline template |
| Integrating late data into closed partitions | Static or dynamic late data integrator — see `references/error-management.md` |

**Backfilling pipelines that have a lookback window:** if each run already reprocesses
the previous N days (a static late-data lookback), backfilling consecutive runs creates
overlapping, duplicated work — replaying only the most recent run already covers the
window. Account for the window before deciding which runs to replay.

**Snowball effect:** any backfill that rewrites partitions consumers have already read
forces them to backfill too, and their consumers in turn. Notify direct consumers of
every backfill and let them decide; where possible, mark replayed/backfilled rows via
`_batch_id` so consumers can distinguish them.

Always compact after large backfills:

```python
spark.sql("""
    CALL catalog.system.rewrite_data_files(
        table => 'bronze.events',
        strategy => 'binpack',
        where => 'event_ts >= "2024-01-01" AND event_ts < "2024-04-01"',
        options => map('target-file-size-bytes', '536870912')
    )
""")
```

---

## Table maintenance

Schedule these for every bronze table. Without maintenance, metadata grows unbounded
and small files from streaming degrade read performance:

```python
def maintain_bronze_table(table: str):
    # 1. Compact small files (critical for streaming tables)
    spark.sql(f"""
        CALL catalog.system.rewrite_data_files(
            table => '{table}',
            strategy => 'binpack',
            options => map('target-file-size-bytes', '536870912', 'min-file-size-bytes', '67108864')
        )
    """)

    # 2. Expire old snapshots — retain enough for replay needs (7–30 days for bronze)
    spark.sql(f"""
        CALL catalog.system.expire_snapshots(
            table => '{table}',
            older_than => TIMESTAMP '{retention_cutoff}',
            retain_last => 20
        )
    """)

    # 3. Remove orphan files — NEVER set retention shorter than longest write duration
    spark.sql(f"""
        CALL catalog.system.remove_orphan_files(
            table => '{table}',
            older_than => TIMESTAMP '{orphan_cutoff}'
        )
    """)

    # 4. Rewrite manifests for read efficiency
    spark.sql(f"CALL catalog.system.rewrite_manifests('{table}')")
```

**Maintenance cadence:**

| Table type | Compaction | Snapshot expiry |
|---|---|---|
| Streaming ingest | Every 4–6 hours | Daily |
| Hourly batch | After each load | Weekly |
| Daily batch | After each load | Weekly |

**Compaction is a cost-vs-read-performance trade-off, not a fixed schedule.** Compacting
rarely (nightly, off-peak) minimizes compute but leaves readers paying the small-files
tax on recent data all day; compacting aggressively (or inline with ingestion) optimizes
readers at the cost of ingestion throughput and compute. Choose based on who hurts more:
if consumers query mostly recent data, compact more often. Compaction rewrites existing
data into a new snapshot — old files stay on disk until snapshot expiry reclaims them, so
compaction without expiry only *grows* storage. Iceberg's `rewrite_data_files` only
touches files committed before it started, so it's safe to run concurrently with
appending writers.

---

## Common anti-patterns

| Anti-pattern | Why it's harmful | Fix |
|---|---|---|
| Transforming/filtering at bronze | Destroys replay capability and audit trail | Move all logic to silver |
| Using MERGE/upsert at bronze | Breaks streaming compatibility, loses history | Append-only at bronze, MERGE at silver |
| No metadata columns | Cannot trace lineage or detect what's new | Always add `_ingested_at`, `_batch_id`, `_source_system` |
| Processing-time dedup keys | Changes on every run, defeats idempotency | Key from source data fields only |
| Event-time delta column / keys | Late data is silently skipped or changes keys between runs | Use ingestion/append time or sequence numbers |
| Open-ended incremental filters | A replayed run ingests everything since its date — accidental full load | Bound both sides of the ingestion window |
| Ingesting without a readiness check | Partial partitions propagate silently downstream | Gate on `_SUCCESS` marker, snapshot commit, or next-partition convention |
| Dead-letter without monitoring | Hides a fatal failure as "a few bad records" while data quietly disappears | Alert on dead-letter rate; stop the job past a threshold |
| Parsing data during replication | Schema-aware readers silently rewrite values | Copy with raw text APIs or storage-level replication |
| Skipping compaction for streaming | Small files accumulate, read performance collapses | Schedule compaction every 4–6 hours |
| Snapshot retention too short | Replay window shrinks; important snapshots lost | Keep 7–30 days minimum for bronze |
| Orphan file retention < write duration | Deletes in-progress files, corrupts table | Set retention at least 24 hours |
| Hardcoding "today" in pipelines | Makes backfill and replay impossible | Always parameterize date ranges |
| Discarding malformed records | Loses forensic evidence | Write to bronze, flag with `_parse_error` column |

---

## Questions to ask before writing code

When the user's request is ambiguous, ask the relevant questions before proceeding:

**Source and frequency:**
- What is the data source? (database, files, Kafka/stream, API, CDC tool)
- How frequently does data arrive — continuous stream, hourly batch, or daily snapshot?
- Does the source provide timestamps or sequence numbers to detect new/changed records?

**Volume and partitioning:**
- What is the approximate daily data volume in rows and GB?
- What is the primary query access pattern on this bronze table? (by date, by entity, both)

**Schema:**
- Is the source schema stable, or does it change frequently?
- Are there nested/complex fields (JSON blobs, arrays, maps)?

**Idempotency:**
- Can the source re-deliver duplicate records?
- If the pipeline fails mid-run, what is the expected re-run behavior?

**Readiness and triggering:**
- How do you know a source dataset/partition is complete and safe to ingest?
  (flag file, snapshot commit, next-partition convention, notification event)
- Should the pipeline run on a schedule or react to data-arrival events?

**Errors and late data:**
- What should happen to records that fail to parse — and who monitors how many there are?
- Can records arrive late relative to their event time? How late is still worth
  integrating, and do downstream consumers tolerate reopened partitions?

**Operational:**
- What catalog is in use? (REST, Hive Metastore, Glue, etc.)
- What cloud storage provider? (S3, ADLS, GCS)
- Is there a preference for streaming vs micro-batch vs scheduled batch?
- What is the acceptable data latency (seconds, minutes, hours)?
- Does the data cross environments (prod → staging) or regions, and does it contain PII?