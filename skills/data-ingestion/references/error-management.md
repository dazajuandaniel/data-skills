# Error Management at Bronze Ingestion

Deeper patterns for unprocessable records, duplicates, and late data, adapted from
*Data Engineering Design Patterns* (Konieczny, O'Reilly 2025) to the Iceberg + PySpark
bronze context. Read the section relevant to the user's problem.

Two error categories drive the design:
- **Transient errors** (network blips, brief DB unavailability) → handled by retries.
  Retries are exactly why idempotency patterns exist — a retry re-delivers data.
- **Nontransient errors** (malformed payloads, "poison pill" records) → will never
  succeed on retry. These need the Dead-Letter pattern.

---

## Dead-Letter pattern (unprocessable records)

**Problem it solves:** one bad record should not stop a pipeline (especially a streaming
one), but silently dropping it loses forensic evidence and may hide a real outage.

### Architecture

Four components, all required:

1. **Error interception** at every point the job can fail on a record: try/except around
   custom parsing/mapping, or validity checks around error-safe SQL functions.
2. **Dead-letter storage**: a dedicated bronze table (or topic). Choose it for
   resiliency (you don't want a dead-letter strategy for your dead-letter store),
   monitoring ease, and write performance.
3. **Monitoring**: track the dead-letter *write rate*. A trickle is normal; a spike is an
   incident. Define a threshold past which the job should alert or stop — keeping a job
   "green" while 90% of records divert to dead-letter is worse than failing fast.
4. **Replay pipeline** (optional): re-ingests fixed records into the main flow.

### Bronze dead-letter table (Iceberg)

```python
spark.sql("""
    CREATE TABLE IF NOT EXISTS catalog.bronze.events_dead_letter (
        raw_payload    STRING,      -- the original record, untouched
        error_message  STRING,
        error_stage    STRING,      -- where in the pipeline it failed
        _ingested_at   TIMESTAMP,
        _batch_id      STRING,
        _source_system STRING
    ) USING iceberg
    PARTITIONED BY (days(_ingested_at))
    TBLPROPERTIES ('format-version' = '2')
""")
```

Always store the **raw payload plus error metadata** — that is what makes post-analysis
and replay possible.

### Batch implementation (validity-flag split)

Compute a validity flag once, persist/cache, then split into two writes. This is the
standard shape when using error-safe transformations (functions that return NULL instead
of throwing — detect "input present but output NULL" as the error signal):

```python
from pyspark.sql import functions as F

parsed = raw_df.withColumn("parsed", F.from_json("value", schema))
flagged = parsed.withColumn(
    "is_valid",
    ~(F.col("value").isNotNull() & F.col("parsed").isNull())
)
flagged.persist()   # avoid recomputing the source twice

flagged.filter("is_valid").drop("is_valid", "value") \
    .writeTo("catalog.bronze.events").append()

flagged.filter("NOT is_valid") \
    .select(F.col("value").alias("raw_payload"),
            F.lit("json_parse").alias("error_stage"), ...) \
    .writeTo("catalog.bronze.events_dead_letter").append()
```

In streaming, do the same split inside `foreachBatch`, or use the framework's side
outputs if available (Flink's `OutputTag` is the canonical example — yield bad records
to the side output in the map function's except branch and sink it separately).

### Consequences to warn users about

- **Snowball backfilling:** replaying dead-lettered records into partitions consumers
  already processed forces those consumers (and theirs) to backfill. Either accept the
  loss, or replay and notify all direct consumers.
- **Identify replayed rows:** add a marker (boolean column, or richer replay metadata:
  replay job name/version/time, distinct `_batch_id`) so consumers can filter or audit.
- **Ordering breaks:** a replayed record arrives out of order relative to its neighbors;
  session-building or order-sensitive consumers must tolerate this.
- **Error vs failure:** dead-letter handles *records*; it must not mask a *systemic*
  failure. That's what the rate alert is for.

---

## Windowed Deduplicator

Duplicates are the normal consequence of at-least-once delivery (producer retries,
Kafka redeliveries). Deduplicate within a **bounded scope** — the current batch for
batch jobs, a time window for streaming.

**Batch:** `dropDuplicates([cols])` on the chosen identity columns, or in SQL a
`ROW_NUMBER() OVER (PARTITION BY identity_cols ORDER BY ...) = 1` filter. Scope is the
current dataset; extending across past batches costs compute and belongs at silver.

**Streaming:** the state store must remember seen keys, and a watermark bounds how long:

```python
deduped = (events
    .withWatermark("event_time", "10 minutes")   # state retention AND lateness bound
    .dropDuplicates(["visit_id", "event_time"]))
```

Trade-off to surface: a short window misses duplicates that arrive farther apart; a long
window grows state (memory + checkpoint size). There is no free lunch — pick the window
from the source's actual redelivery behavior.

Two honest caveats:
- **Exactly-once processing ≠ exactly-once delivery.** A retried sink write can still
  duplicate output unless the sink write itself is idempotent (keyed) or transactional.
- A restarted job may reprocess records despite dedup logic; that is the accepted
  trade-off of automatic retry handling.

---

## Late data

### Concepts

- **Event time** = when the action happened; **processing time** = when the pipeline saw
  it. Processing time is never late; event time frequently is (offline buffering, slow
  networks).
- **Watermark** = `MAX(event_time seen) − allowed_lateness`. Records older than the
  watermark are classified late. The tracker must be **monotonically increasing** —
  per-partition trackers use MAX, never MIN, or the job gets "stuck in the past"
  (state never closes, or closed states must reopen).
- With multiple sources/partitions, the *global* watermark can follow the slowest input
  (MIN across sources: fewer records classified late, bigger buffered state) or the
  fastest (MAX: smaller state, but a lagging source's records get dropped wholesale —
  dangerous under source skew). Monitor late-event counts either way.

In Spark Structured Streaming, `withWatermark("event_time", "1 hour")` detects and
*drops* late records but gives no easy hook to capture them; Flink exposes the current
watermark in process functions and side outputs, so late records can be captured and
routed (e.g., to a late-events topic/table). If capturing late events is a hard
requirement of a streaming job, that is a point in Flink's favor.

### Should bronze even care?

If bronze partitions by **ingestion time**, nothing is ever "late" at bronze — every
record lands in the current run's partition, and event-time lateness becomes the silver
layer's problem (this is a deliberate shift, not a fix; downstream event-time consumers
inherit it). If bronze partitions by **event time**, late records reopen closed
partitions and the integration patterns below apply.

### Static Late Data Integrator

Each run reprocesses the current period **plus a fixed lookback window** (e.g., the last
14 days), using dynamic partition overwrite so reruns are idempotent:

```python
# run for execution_date D with lookback N:
# reprocess partitions [D-N, D] every run
for date in dates_between(execution_date - lookback, execution_date):
    ingest_bronze(source_path, date, date, batch_id=f"{run_id}-{date}")
```

In Airflow, generate the lookback tasks with Dynamic Task Mapping (`task.expand(...)`)
from the execution date so backfills compute the same window.

Rules:
- The late-data tasks must be **part of the main pipeline**, not separate ad hoc DAGs —
  otherwise overlapping windows double-process.
- For **stateful** consumers (sessionization, running aggregates), integrate late data
  *before* processing the current period — the current result depends on a correct
  history. Stateless pipelines can order it either way.
- **Backfilling a lookback pipeline:** consecutive runs overlap; replaying only the most
  recent run usually covers the whole window. Don't replay every run.
- Wasteful when most periods have no late data; data older than the window is lost.

### Dynamic Late Data Integrator

Reprocess **only the partitions that actually changed**, however old. Requires knowing
each partition's last modification time and each pipeline's last processing time:

- **Last modification:** Iceberg exposes it natively —
  `SELECT partition, last_updated_at FROM catalog.db.table.partitions`
  (BigQuery: `INFORMATION_SCHEMA.PARTITIONS.last_modified_timestamp`). For stores
  without it, derive from the commit log (e.g., Delta's `DeltaLog.getChanges`) or
  maintain it yourself.
- **State table:** `(partition, last_processed_time, is_processed)` maintained by the
  pipeline. Partitions to backfill = modified after last processed, earlier than the
  current partition, and not already in flight.

Concurrency rules (when `max_active_runs > 1`): without an `is_processed` in-flight
flag, parallel runs pick the same late partitions twice. Mark partitions as being
processed at the start, clear the flag when the partition gets new data, and make the
selection task depend on its own previous run (`depends_on_past=True`) to serialize the
race-prone step — accepting that a failure there blocks subsequent runs until manual
intervention.

Caveat for stateful downstream jobs: a very old late partition (e.g., 30 days back)
forces regenerating *every* run since then. If that is unacceptable, cap even the
dynamic integrator with a maximum accepted lateness.

### Readiness interaction

If consumers treat event-time partitions as closed (next-partition convention or marker
file), late integration violates that contract. Either declare closed partitions
immutable (and drop late data), or explicitly publish mutability rules and notify
consumers on every reopen.

---

## Filter observability (Filter Interceptor)

Bronze pipelines should filter almost nothing, but where filtering exists (e.g., the
validity split above), make each condition observable — engines collapse multiple
filters into one plan node, so a sudden jump from 15% to 90% filtered is undiagnosable
from the plan alone. Wrap each condition with a counter (Spark accumulators in a
`mapInPandas`/filter function) or, in SQL, compute a `status_flag` CASE column in a
subquery and aggregate counts per flag before writing valid rows. Emit the per-condition
counts as metrics with each run; in streaming, bucket counts into time windows so trends
are visible.

---

## Fault tolerance (Checkpointer) — quick reference

Streaming jobs must persist their position (and state) outside the job's lifecycle:
Spark Structured Streaming and Flink do this via the checkpoint location; Kafka
consumers via `__consumer_offsets`; Kinesis KCL via DynamoDB.

- Checkpoint **after** processing → at-least-once (duplicates on retry; pair with keyed
  idempotency or dedup). Checkpoint **before** processing → at-most-once (data loss).
  Exactly-once delivery needs idempotent or transactional sinks on top of checkpointing.
- Checkpoint frequency is a latency-vs-reprocessing trade-off: frequent checkpoints slow
  the job slightly; infrequent ones widen the replay window after a crash. Stateful jobs
  pay more per checkpoint (state is much bigger than offsets).
- Never change the checkpoint location, query shape, or output schema of a running
  stream — the offsets become unusable and the job re-ingests from the beginning.