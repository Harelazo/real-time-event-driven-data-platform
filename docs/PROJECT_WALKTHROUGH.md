# Project Walkthrough — Real-Time Event-Driven Data Platform

## Purpose of This Document

This document is a compact technical reference for understanding and presenting the project later.

It is not a setup guide and it is not meant to replace the README.

Use it to quickly remember:

* what problem the project solves
* how events move through the system
* why Kafka, Bronze, Curated, and Parquet have different responsibilities
* how at-least-once delivery affects the design
* how failures and replay are handled
* why duplicates are allowed in Bronze
* how downstream deduplication works
* how schema evolution is handled
* how offline backfill works
* how Data Quality differs from event validation
* how DuckDB analytics and the Streamlit dashboard fit into the architecture
* which decisions are intentional tradeoffs rather than missing features

---

## 1. Project in One Paragraph

Real-Time Event-Driven Data Platform is an end-to-end Data Engineering project that generates deterministic order lifecycle events, publishes them to Apache Kafka, validates and normalizes them with version-aware Pydantic contracts, writes them to partitioned Parquet storage through micro-batches, and exposes deduplicated analytical views using DuckDB.

The system deliberately uses at-least-once ingestion semantics. Because a crash can occur after Parquet is published but before Kafka offsets are committed, duplicate physical records may appear in Bronze. The analytical Curated layer removes those duplicates deterministically by `event_id`.

The project also demonstrates dead-letter queue handling, consumer groups and partition assignment, schema evolution, analytical SQL, lifecycle anomaly detection, offline reconstruction from persisted Bronze data, dataset-level Data Quality checks, structured observability, automated testing, GitHub Actions CI, and a local Streamlit analytics dashboard.

---

## 2. The Problem the Project Solves

An event-driven data pipeline must handle more than simply moving JSON messages from one place to another.

The system must answer questions such as:

1. How are events transported between producers and consumers?
2. How can several consumers safely divide work?
3. How do we validate individual events?
4. What happens when an event is invalid?
5. When is it safe to commit a Kafka offset?
6. What happens if the application crashes between persistence and commit?
7. How are duplicate events handled?
8. How do historical and newer schema versions coexist?
9. How can analytical state be rebuilt without requiring Kafka?
10. How do we validate the quality of the persisted dataset?
11. Where should business metrics be calculated?
12. How can the system be demonstrated locally without paid infrastructure?

The architecture of this project is built around those questions.

---

## 3. High-Level Architecture

The main streaming path is:

```text
Producer
    ↓
Kafka
orders.events.v1
    ↓
Consumer Group
    ↓
Version-aware Pydantic validation
    ↓
Normalization
    ↓
Micro-batch
    ↓
PyArrow / Parquet
    ↓
Bronze
data/bronze/order_events/
    ↓
DuckDB
    ↓
Curated deduplicated view
    ↓
Order lifecycle
    ↓
Metrics / Event Sequence / Anomalies
    ↓
Data Quality
    ↓
Streamlit Dashboard
```

Invalid events take a separate path:

```text
Kafka record
    ↓
Validation fails
    ↓
Build DLQ record
    ↓
Publish to orders.events.dlq.v1
    ↓
Confirm DLQ delivery
    ↓
Commit source Kafka message
```

Existing persisted data also supports an offline path:

```text
Existing Bronze Parquet
    ↓
Offline rebuild
    ↓
Curated deduplication
    ↓
Existing analytical SQL
    ↓
Lifecycle / Metrics / Sequence / Anomalies
```

---

## 4. Event Model

The project models an order lifecycle using four event types:

```text
order_created
payment_completed
order_cancelled
order_shipped
```

Every event contains a common envelope:

```text
event_id
event_type
schema_version
occurred_at
order_id
payload
```

The payload depends on the event type.

For example:

```text
order_created
    customer_id
    amount
    currency
    item_count
```

```text
payment_completed
    payment_method
    transaction_id
```

```text
order_cancelled
    reason
```

```text
order_shipped
    carrier
    tracking_id
```

The project uses strict Pydantic models with:

```text
strict=True
extra="forbid"
```

This means unexpected fields and incompatible field types are rejected rather than silently accepted.

---

## 5. Deterministic Event Generation

The producer does not rely on uncontrolled random data.

The generator accepts:

```text
event_count
seed
order_created_version
```

A fixed seed produces a reproducible event sequence.

Order IDs include the seed:

```text
order-{seed}-{order_number}
```

Example:

```text
order-42-000001
```

Event IDs are generated deterministically using UUID5 from:

```text
seed
+
event_number
```

This is useful because the same input produces the same logical events.

That makes:

* testing easier
* duplicate demonstrations predictable
* analytics reproducible
* debugging easier

---

## 6. Generated Order Lifecycles

Each order begins with:

```text
order_created
```

The generator then follows one of the supported lifecycle paths.

Typical successful path:

```text
order_created
    ↓
payment_completed
    ↓
order_shipped
```

Alternative path:

```text
order_created
    ↓
order_cancelled
```

Not every paid order is necessarily shipped because the generator intentionally allows some lifecycle variation.

Event timestamps begin from a deterministic base:

```text
2026-01-01 12:00 UTC
```

and progress by one second per generated event.

---

## 7. Kafka Topics

The main topic is:

```text
orders.events.v1
```

The expected clean local configuration is:

```text
3 partitions
replication factor 1
```

The DLQ topic is:

```text
orders.events.dlq.v1
```

with:

```text
1 partition
replication factor 1
```

The local project uses one Kafka broker because the goal is to demonstrate event-processing behavior rather than Kafka cluster administration.

---

## 8. Why the Main Topic Has Three Partitions

A Kafka partition is an ordered section of a topic.

With one partition:

```text
topic
    ↓
partition 0
```

all messages are handled through one ordered stream.

With three partitions:

```text
orders.events.v1
    ├── partition 0
    ├── partition 1
    └── partition 2
```

Kafka can distribute work between consumers in the same consumer group.

For example:

```text
Consumer A
    partition 0
    partition 1

Consumer B
    partition 2
```

The exact assignment can change during a rebalance.

The important principle is:

```text
one partition
→ at most one active consumer
  within the same consumer group
```

at a given time.

---

## 9. Kafka Message Key

The producer sends:

```text
key = order_id
```

This is important because Kafka uses the message key when selecting a partition.

Events sharing the same `order_id` therefore follow the same key-partitioning strategy.

The design helps preserve partition-level ordering for events belonging to the same order.

---

## 10. Consumer Groups

Consumers use:

```text
group.id
```

to identify the consumer group.

Two consumers with the same group ID cooperate.

Example:

```text
consumer-1
group = portfolio-demo

consumer-2
group = portfolio-demo
```

Kafka distributes topic partitions between them.

Consumers using different group IDs behave independently and can each process the stream.

---

## 11. Offset Management

The consumer is configured with:

```text
enable.auto.commit = false
```

Kafka offsets are committed explicitly.

The consumer therefore controls the point at which a source record is considered successfully handled.

This is one of the most important reliability boundaries in the project.

---

## 12. Valid Event Processing Flow

For valid events, the intended sequence is:

```text
poll Kafka record
    ↓
validate event
    ↓
normalize event
    ↓
add row to MicroBatch
    ↓
publish Parquet
    ↓
commit Kafka offsets
```

The consumer does not intentionally commit the source offset before Parquet publication succeeds.

That means a failed storage operation does not tell Kafka that the record was successfully persisted.

---

## 13. Micro-Batching

The consumer does not write one Parquet file per Kafka event.

Instead it uses:

```python
MicroBatch
```

with:

```text
MAX_BATCH_RECORDS = 100
MAX_BATCH_WAIT_SECONDS = 5
```

The batch flushes when either:

```text
100 records are accumulated
```

or:

```text
5 seconds have elapsed
```

The batch also tracks the highest next offset for each Kafka partition.

Example:

```text
partition 0 processed offset 15
→ next offset = 16

partition 1 processed offset 9
→ next offset = 10
```

These next offsets are committed only after successful publication.

---

## 14. Why Micro-Batching Exists

Without batching, a naive implementation could produce:

```text
1 Kafka event
→ 1 Parquet file
```

For large streams this creates a small-file problem.

Instead:

```text
many events
→ one bounded batch
→ fewer Parquet files
```

This is more appropriate for analytical storage.

The project keeps the batching logic intentionally small and understandable rather than introducing a larger streaming framework.

---

## 15. Normalization

Validated Pydantic events have different payload structures.

Analytics should not need a separate physical Parquet schema for every event type.

The normalization layer converts supported events into one stable row structure.

Common columns include:

```text
event_id
event_type
schema_version
occurred_at
order_id
```

Order-created columns:

```text
customer_id
amount
currency
item_count
sales_channel
```

Payment columns:

```text
payment_method
transaction_id
```

Cancellation column:

```text
reason
```

Shipment columns:

```text
carrier
tracking_id
```

Kafka metadata is also preserved:

```text
kafka_topic
kafka_partition
kafka_offset
ingested_at
```

Finally:

```text
event_date
```

is derived from `occurred_at`.

Fields that do not apply to a particular event type remain `NULL`.

---

## 16. Bronze Storage

The normalized rows are persisted under:

```text
data/bronze/order_events/
```

The dataset is partitioned by:

```text
event_date
```

Example:

```text
data/
└── bronze/
    └── order_events/
        └── event_date=2026-01-01/
            ├── batch_<uuid>.parquet
            └── batch_<uuid>.parquet
```

Bronze represents the persisted ingestion layer.

It keeps:

* normalized event fields
* event identity
* Kafka source metadata
* ingestion timestamp
* partition date

Bronze is not the same thing as Curated data.

---

## 17. Temporary File Publication

Parquet publication uses a temporary directory:

```text
data/temp/
```

The flow is:

```text
create PyArrow table
    ↓
write temporary file
    ↓
move temporary file
to final Bronze location
```

The final file only appears in the Bronze dataset after the temporary write succeeds.

Temporary files are cleaned up using a `finally` block.

This gives the project a clear publication boundary.

---

## 18. At-Least-Once Semantics

The platform intentionally demonstrates:

```text
at-least-once ingestion
```

It does not claim:

```text
exactly-once
```

The important failure scenario is:

```text
Kafka record processed
    ↓
Parquet successfully published
    ↓
application crashes
    ↓
Kafka offset not committed
```

When the consumer restarts:

```text
Kafka delivers the record again
```

The event can therefore be persisted a second time.

That produces:

```text
multiple physical Bronze rows
```

for:

```text
one logical event_id
```

This is expected behavior.

---

## 19. Why Bronze Allows Duplicates

The project deliberately does not pretend the duplicate never happened.

Bronze acts as a persisted ingestion layer.

A duplicate may come from:

1. an intentional producer duplicate
2. replay after a crash
3. replay of the same source record for another reason

The architecture accepts:

```text
possible Bronze duplicate
```

because the alternative could be incorrectly committing data that has not been safely persisted.

The mental model is:

```text
at-least-once
+
possible duplicate physical records
+
downstream logical deduplication
```

---

## 20. Failure Injection

The consumer includes explicit failure-injection options.

They exist to demonstrate processing boundaries rather than as production application features.

Supported examples include:

```text
--crash-before-processing
--crash-after-processing
--crash-after-publish-before-commit
--crash-after-commit
```

The most important case is:

```text
--crash-after-publish-before-commit
```

because it demonstrates why at-least-once delivery can create Bronze duplicates.

---

## 21. Sink Failure Behavior

If Parquet publication raises an exception:

```text
publish_rows()
    ↓
exception
```

the consumer:

```text
does not commit the source offsets
```

The batch remains logically uncommitted.

The error is logged with:

```text
failure_category = parquet_sink
```

and the exception propagates.

This is preferable to silently acknowledging records that were never successfully published.

---

## 22. Dead-Letter Queue

Not every Kafka message is a valid supported event.

Validation may fail because of:

* malformed JSON
* missing required fields
* invalid field values
* unexpected fields
* unsupported event/schema-version combinations

These records should not enter Bronze as valid events.

They are routed to:

```text
orders.events.dlq.v1
```

---

## 23. DLQ Record

The DLQ payload preserves:

```text
original_payload
validation_error
source_topic
source_partition
source_offset
failed_at
```

This makes the failure inspectable later.

The important order is:

```text
validation fails
    ↓
publish DLQ record
    ↓
flush producer
    ↓
confirm successful delivery
    ↓
commit original Kafka record
```

If DLQ publication fails, the source record is not intentionally committed.

This prevents silent loss of the poison event.

---

## 24. Why Valid Pending Records Are Flushed Before a DLQ Record

The consumer can already have valid records waiting in the micro-batch when an invalid event arrives.

Before processing the invalid record's DLQ path, the consumer flushes the pending valid batch.

This preserves a clearer ordering between successfully processed data and the later source offset commit for the invalid message.

---

## 25. Curated Layer

DuckDB creates two important views:

```text
bronze_order_events
curated_order_events
```

The Bronze view reads Parquet directly.

The Curated view performs logical deduplication.

The distinction is:

```text
Bronze
= persisted physical ingestion occurrences

Curated
= one analytical row per logical event
```

---

## 26. Reading Parquet with DuckDB

The Bronze view uses:

```sql
read_parquet(
    ...,
    union_by_name = true
)
```

This allows files with compatible historical schemas to be read together by column name.

That becomes especially important during schema evolution.

---

## 27. Deterministic Deduplication

Curated deduplicates by:

```text
event_id
```

DuckDB assigns:

```sql
ROW_NUMBER()
```

inside each `event_id`.

Occurrences are ordered by:

```text
ingested_at
→ kafka_partition
→ kafka_offset
```

Then Curated keeps:

```text
occurrence_rank = 1
```

This makes the retained occurrence deterministic according to explicit ordering rules.

---

## 28. Duplicate Metrics

The project separately measures:

```text
raw_count
unique_event_count
duplicate_count
```

where:

```text
duplicate_count
=
raw_count - COUNT(DISTINCT event_id)
```

This allows the dashboard and Data Quality layer to show that duplicates exist in Bronze without allowing them to distort downstream analytics.

---

## 29. Order Lifecycle Analytics

Curated events feed:

```text
order_lifecycle
```

This view creates one row per:

```text
order_id
```

It derives:

```text
created_at
paid_at
cancelled_at
shipped_at
```

and also counts each lifecycle event type.

The lifecycle view therefore turns an event stream into an order-level analytical representation.

---

## 30. Business Metrics

`order_metrics` calculates:

```text
total_orders
paid_orders
cancelled_orders
shipped_orders
payment_completion_rate
cancellation_rate
avg_creation_to_payment_seconds
avg_creation_to_shipment_seconds
```

These definitions live in version-controlled SQL.

The Streamlit application does not redefine them.

---

## 31. Event Sequencing

`order_event_sequence` keeps event-level rows and adds:

```text
event_position
```

using:

```sql
ROW_NUMBER() OVER (
    PARTITION BY order_id
    ORDER BY
        occurred_at,
        ingested_at,
        kafka_partition,
        kafka_offset
)
```

This gives each event a deterministic position within its order lifecycle.

---

## 32. Lifecycle Anomalies

The project detects several lifecycle anomalies.

### First event is not `order_created`

```text
first_event_is_not_order_created
```

### Shipment with no prior payment

```text
shipment_without_prior_payment
```

### Shipment after cancellation

```text
shipment_after_cancellation
```

These rules use the existing event sequence rather than creating a separate Python implementation.

---

## 33. Schema Evolution

The project demonstrates schema evolution specifically for:

```text
order_created
```

Version 1 contains:

```text
customer_id
amount
currency
item_count
```

Version 2 adds:

```text
sales_channel
```

The event is still:

```text
event_type = order_created
```

but its:

```text
schema_version
```

changes from:

```text
1
```

to:

```text
2
```

---

## 34. Version-Aware Validation

The Pydantic event adapter discriminates first by:

```text
schema_version
```

and then by:

```text
event_type
```

Supported combinations are currently:

```text
order_created v1
order_created v2

payment_completed v1
order_cancelled v1
order_shipped v1
```

A future unsupported combination is rejected by validation.

It does not silently pass into Bronze.

---

## 35. Stable Downstream Schema

Both:

```text
order_created v1
```

and:

```text
order_created v2
```

are normalized into the same Parquet schema.

For v1:

```text
sales_channel = NULL
```

For v2:

```text
sales_channel = value
```

This gives downstream consumers a stable analytical column.

Analytics therefore does not need a separate table or SQL implementation for every supported historical version.

---

## 36. Why Historical Bronze Is Not Rewritten

When `sales_channel` was introduced, old Parquet files were not rewritten.

This is intentional.

Historical persisted data remains historical.

Instead:

```text
old Parquet
+
new Parquet
+
union_by_name = true
```

allows the compatible schemas to coexist.

Missing historical values naturally appear as:

```text
NULL
```

---

## 37. Compatibility Model

The project does not attempt to implement a universal schema-compatibility framework.

Its compatibility model is intentionally scoped.

The demonstrated compatible change is:

```text
existing event
+
additive field
+
stable normalized downstream representation
```

The existing meaning of v1 fields remains unchanged.

Historical files remain readable.

Downstream SQL continues to work.

Unsupported future versions are rejected rather than guessed.

---

## 38. Why There Is No Schema Registry

A production platform may use a Schema Registry and formal compatibility enforcement.

That is intentionally outside the scope of this project.

The goal here is to demonstrate the engineering concepts directly:

```text
explicit schema_version
version-aware validation
normalization
stable analytical schema
historical compatibility
unsupported-version handling
```

without adding infrastructure only for portfolio appearance.

---

## 39. Offline Replay / Backfill

The project supports rebuilding downstream analytical state from existing Bronze Parquet.

The entry point is:

```text
python -m backfill.app
```

The rebuild path is:

```text
Bronze Parquet
    ↓
create_deduplicated_views()
    ↓
order_lifecycle.sql
    ↓
order_metrics.sql
    ↓
order_event_sequence.sql
    ↓
order_anomalies.sql
```

Kafka is not needed for this path.

---

## 40. Full vs Date-Bounded Rebuild

Without a date:

```text
data/bronze/order_events/event_date=*/*.parquet
```

is read.

With:

```text
--event-date 2026-01-01
```

only:

```text
event_date=2026-01-01/*.parquet
```

is used.

This allows analytical reconstruction to be scoped to one persisted partition when needed.

---

## 41. Why Backfill Reuses Existing Logic

The backfill does not contain another copy of the analytics logic.

It calls:

```python
create_deduplicated_views()
```

and executes the same SQL files used elsewhere in the project.

The principle is:

```text
normal analytical path
and
offline rebuild path
```

should not develop different definitions of:

```text
deduplication
lifecycle
metrics
sequence
anomalies
```

Reusing the same logic reduces drift.

---

## 42. Kafka Replay vs Offline Backfill

These are different concepts.

### Kafka replay

```text
read source Kafka messages again
```

The ingestion path runs again.

This can create new Bronze occurrences.

### Offline backfill

```text
read already persisted Bronze
```

and rebuild downstream analytical state.

No Kafka re-consumption is required.

The important distinction is:

```text
Kafka replay
= replay source events

Offline backfill
= reconstruct derived state
```

---

## 43. Data Quality vs Pydantic Validation

These two layers answer different questions.

### Pydantic

```text
Is this individual event valid?
```

Examples:

* required fields
* valid type
* valid schema version
* positive amount
* positive item count

### Data Quality

```text
Does the persisted dataset still satisfy
the guarantees expected from this layer?
```

Examples:

* required Bronze metadata is present
* only supported schema-version combinations exist
* partition date matches event timestamp
* Curated is actually unique
* lifecycle behavior is valid

An event can individually pass Pydantic validation while the dataset as a whole still has a Data Quality problem.

---

## 44. Data Quality Result Model

Each quality check returns:

```text
check_name
status
observed
expected
details
```

Status can be:

```text
PASS
WARN
FAIL
```

This makes checks both machine-readable and understandable in the CLI/dashboard.

---

## 45. Bronze Data Quality Checks

Bronze checks include:

### Required fields

Important event identity and Kafka metadata fields must not be `NULL`.

### Supported schemas

Persisted:

```text
event_type
+
schema_version
```

combinations must be among those implemented by the project.

### Event-date consistency

```text
event_date
```

must match:

```text
DATE(occurred_at)
```

### `order_created` business values

Important values such as:

```text
amount
item_count
```

must remain valid.

### Duplicate measurement

Duplicate `event_id` occurrences are counted.

---

## 46. Why a Bronze Duplicate Is WARN

A Bronze duplicate is:

```text
WARN
```

not automatically:

```text
FAIL
```

because Bronze duplicates are possible by design under at-least-once processing.

The system should make the duplicate visible.

It should not incorrectly claim that its presence means the ingestion architecture failed.

---

## 47. Why a Curated Duplicate Is FAIL

Curated has a stronger contract:

```text
one logical row per event_id
```

If Curated contains duplicate event IDs:

```text
FAIL
```

is appropriate.

That means downstream deduplication is no longer satisfying its guarantee.

---

## 48. Lifecycle Data Quality

The Data Quality runner reuses:

```text
order_anomalies
```

for lifecycle checks.

It verifies:

```text
first event is order_created
shipment requires prior payment
shipment does not occur after cancellation
```

This again avoids implementing the same business rule independently in multiple layers.

---

## 49. Data Quality CLI

The report can be run with:

```bash
python -m quality.app
```

The CLI provides:

```text
overall status
+
individual checks
+
PASS / WARN / FAIL details
```

The same underlying quality logic is also consumed by the dashboard.

---

## 50. Dashboard Architecture

The dashboard is deliberately a presentation layer.

Its flow is:

```text
Bronze
    ↓
rebuild_downstream_views()
    ↓
Curated + analytical SQL
    ↓
Data Quality
    ↓
dashboard/data.py
    ↓
dashboard/app.py
    ↓
Streamlit
```

The key architectural rule is:

```text
SQL / Quality
= calculate

dashboard/data.py
= retrieve

dashboard/app.py
= present
```

---

## 51. Why Analytics Are Not Reimplemented in Streamlit

The dashboard does not recalculate:

```text
payment rate
cancellation rate
deduplication
anomalies
Data Quality rules
```

Those definitions already exist elsewhere.

If Streamlit implemented its own copies, two definitions could drift apart.

The UI therefore retrieves existing results instead.

---

## 52. Dashboard Content

The Overview section displays:

```text
Total Orders
Payment Rate
Cancellation Rate
Bronze Duplicates
```

Lifecycle displays:

```text
Paid Orders
Cancelled Orders
Shipped Orders
Unique Events
Avg. Creation → Payment
Avg. Creation → Shipment
```

Additional sections include:

```text
Duplicate Metrics
Schema Versions
Anomalies
Data Quality
```

---

## 53. Dashboard Event-Date Filter

The sidebar supports:

```text
All dates
```

or:

```text
Specific date
```

The chosen date is passed to:

```python
load_dashboard_data(event_date=...)
```

which eventually calls:

```python
rebuild_downstream_views(event_date=...)
```

This means:

```text
filter
→ changes data scope
```

but:

```text
filter
≠ changes metric definitions
```

The same SQL logic is still used.

---

## 54. Observability

The consumer uses structured JSON logging.

Operational events include examples such as:

```text
consumer_started
partitions_assigned
event_validated
event_invalid
batch_flushed
batch_publish_failed
dlq_record_published_and_committed
processing_failed
consumer_closed
```

Useful context can include:

```text
event_id
order_id
event_type
schema_version
partition
offset
failure_category
stage
duration_ms
```

---

## 55. Consumer Metrics

In-process counters include:

```text
consumed_records
valid_records
invalid_records
dlq_records
batches_flushed
files_written
rows_written
processing_failures
```

They are useful for understanding the local consumer run.

The project intentionally does not add Prometheus or another external monitoring platform.

---

## 56. Rebalance Handling

Kafka can revoke partitions during a consumer-group rebalance.

If a rebalance occurs while valid records are still pending in the current batch, the consumer attempts to flush the batch before completing the revoke handling.

This protects the current processing boundary from casually discarding accumulated rows during partition ownership changes.

---

## 57. Consumer Shutdown

When the consumer is stopped through a keyboard interruption:

```text
KeyboardInterrupt
```

the consumer closes and final metrics are logged.

The project should not be interpreted as a production daemon with advanced lifecycle orchestration.

It is a local portfolio implementation focused on the important data-processing semantics.

---

## 58. Automated Testing

The project includes automated tests covering major behavioral boundaries.

Areas include:

```text
contracts
generator determinism
producer behavior
Parquet sink
micro-batching
failure before Kafka commit
deduplication
analytics
schema evolution
observability
offline backfill
Data Quality
dashboard data
```

Tests use deterministic local data and test doubles where that makes the behavior easier to isolate.

---

## 59. Why Automated Tests Do Not Need a Live Kafka Broker

Unit and focused integration tests should be:

```text
fast
deterministic
repeatable
```

A live Kafka broker would make many internal behavioral tests slower and more fragile.

Therefore Kafka interactions are mocked or represented by test doubles where appropriate.

The real local Kafka environment remains important for the final demonstration of:

```text
partitions
consumer groups
rebalance behavior
actual message transport
DLQ
```

The project does not claim that mocked tests alone prove live Kafka behavior.

---

## 60. Continuous Integration

GitHub Actions runs:

```text
checkout
    ↓
Python 3.14
    ↓
python -m pip install -e ".[dev]"
    ↓
python -m pytest -q
```

This verifies that the project can be installed as a package and tested without manually setting:

```text
PYTHONPATH=src
```

---

## 61. Python Packaging

The project uses a `src/` package layout.

`pyproject.toml` configures:

```text
package-dir = src
```

and discovers packages underneath it.

The intended development installation is:

```bash
python -m pip install -e ".[dev]"
```

After installation, commands such as:

```text
python -m producer.app
python -m consumer.app
python -m backfill.app
python -m quality.app
```

can be used directly.

---

## 62. Local Kafka Bootstrap

The helper script:

```text
scripts/bootstrap_kafka.sh
```

does:

```text
docker compose up -d broker
    ↓
wait until Kafka responds
    ↓
create topics if they do not exist
    ↓
describe topics
```

Important limitation:

```text
--if-not-exists
```

does not enforce the desired partition count on an already existing incorrectly configured topic.

The script guarantees the intended configuration for a clean local environment.

It does not act as a complete Kafka configuration reconciliation tool.

---

## 63. Python Setup Script

The helper:

```text
scripts/setup_python.sh
```

expects:

```text
Python 3.14
```

It:

```text
creates .venv if needed
    ↓
activates it
    ↓
installs project + dev dependencies
    ↓
runs the test suite
```

This provides a reproducible clean-machine entry point.

---

## 64. Technology Choices

The project intentionally uses:

```text
Python
Apache Kafka
Pydantic
PyArrow
Parquet
DuckDB
Streamlit
pytest
Docker Compose
GitHub Actions
```

Each technology has a limited responsibility.

### Kafka

Event transport and replayable source log.

### Pydantic

Per-event contract validation.

### PyArrow / Parquet

Persistent analytical storage.

### DuckDB

Local analytical SQL over Parquet.

### Streamlit

Local presentation layer.

### pytest

Behavioral verification.

---

## 65. Important Design Decision — At-Least-Once

The project intentionally avoids an exactly-once claim.

Why?

Because the actual boundary is:

```text
persist
→ commit
```

and a crash can occur between them.

The system acknowledges that reality and designs around it.

This is more valuable than claiming a stronger guarantee that the implementation does not provide.

---

## 66. Important Design Decision — Bronze vs Curated

Bronze and Curated have different contracts.

### Bronze

```text
What was persisted by ingestion?
```

### Curated

```text
What logical event should analytics see?
```

Trying to force both responsibilities into one layer would hide useful ingestion behavior.

---

## 67. Important Design Decision — Keep Kafka Metadata

The Parquet row stores:

```text
kafka_topic
kafka_partition
kafka_offset
```

This improves:

* traceability
* duplicate investigation
* replay reasoning
* deterministic tie-breaking
* debugging

Kafka metadata is therefore part of the persisted ingestion context.

---

## 68. Important Design Decision — Stable Parquet Schema

The storage layer has an explicit PyArrow schema.

This prevents the physical downstream schema from being accidentally determined by whichever event happened to arrive first.

It also provides one consistent structure across multiple event types and supported schema versions.

---

## 69. Important Design Decision — SQL Owns Analytics

The project keeps:

```text
lifecycle
metrics
sequence
anomalies
```

inside SQL files.

Benefits include:

* definitions are visible
* definitions are version controlled
* DuckDB can execute them directly
* backfill can reuse them
* dashboard can reuse them
* Data Quality can reuse anomaly definitions

---

## 70. Important Design Decision — No Duplicate Transformation Logic

The same analytical path is reused by:

```text
offline backfill
dashboard
Data Quality
```

when possible.

This reduces the number of places where business logic can drift.

---

## 71. Important Design Decision — Zero-Cost Scope

The project is intentionally runnable using:

```text
local machine
Docker
open-source libraries
GitHub Actions
```

It does not require:

```text
paid cloud storage
managed Kafka
managed warehouse
managed orchestration
```

This keeps the portfolio project reproducible.

---

## 72. Intentional Non-Goals

The project intentionally does not add:

```text
Spark
Airflow
Kubernetes
Kafka transactions
exactly-once
Schema Registry
S3 / MinIO
Iceberg
Delta Lake
dbt
Prometheus
Grafana
production backend
authentication
custom frontend
```

These technologies may be valid production choices.

They are not necessary to demonstrate the engineering concepts targeted here.

---

## 73. What Would Change in Production

A production system might require:

### Kafka

```text
multiple brokers
replication
monitoring
capacity planning
retention management
security
```

### Storage

```text
durable shared object storage
lifecycle policies
data catalog
access control
```

### Schema Governance

```text
formal schema registry
compatibility policies
ownership process
```

### Observability

```text
centralized logs
metrics backend
dashboards
alerts
SLOs
```

### Deployment

```text
container orchestration
secrets management
environment-specific configuration
deployment automation
```

### Reliability

```text
broader integration testing
disaster recovery
operational runbooks
backfill orchestration
```

Those capabilities are intentionally outside the current portfolio scope.

---

## 74. Most Important Failure Scenario to Explain

If only one failure scenario is remembered before an interview, remember this one:

```text
Kafka event
    ↓
consumer validates
    ↓
event written to Parquet
    ↓
CRASH
    ↓
offset was never committed
    ↓
consumer restarts
    ↓
Kafka delivers event again
    ↓
Bronze contains duplicate event_id
    ↓
Curated keeps one logical occurrence
```

That single example explains:

```text
at-least-once
offset management
failure boundary
Bronze semantics
replay
deduplication
Curated semantics
```

---

## 75. Most Important Schema-Evolution Scenario

Remember:

```text
order_created v1
    ↓
no sales_channel

order_created v2
    ↓
sales_channel added
```

Both versions:

```text
validate according to their version
    ↓
normalize to stable Parquet schema
```

Historical files are not rewritten.

DuckDB reads:

```text
old files
+
new files
```

using:

```text
union_by_name = true
```

Unsupported future versions go to the DLQ instead of silently entering analytics.

---

## 76. Most Important Data Quality Scenario

Remember:

```text
duplicate in Bronze
→ WARN
```

because at-least-once can legitimately create it.

But:

```text
duplicate in Curated
→ FAIL
```

because Curated promises logical uniqueness.

This demonstrates that Data Quality rules depend on the contract of the layer being checked.

---

## 77. Most Important Replay Scenario

Remember the difference:

```text
Kafka replay
→ process source messages again
```

versus:

```text
offline backfill
→ reconstruct downstream views
  from persisted Bronze
```

The second path is valuable because analytical state can be recreated even when replaying Kafka is unnecessary.

---

## 78. Most Important Dashboard Principle

Remember:

```text
dashboard
does not own business logic
```

Instead:

```text
DuckDB / SQL / Quality
→ calculate

dashboard.data
→ retrieve

dashboard.app
→ present
```

This prevents metric definitions from being duplicated inside the UI.

---

## 79. How the Main Components Fit Together

```text
producer/generator.py
    generates deterministic domain events

producer/app.py
    publishes events to Kafka

contracts/events.py
    defines supported contracts and versions

consumer/app.py
    owns Kafka consumption and reliability boundaries

consumer/batch.py
    owns bounded micro-batching and offset tracking

storage/parquet_sink.py
    normalizes events and publishes Bronze Parquet

curated/dedup.py
    builds Bronze and deduplicated Curated DuckDB views

sql/
    defines lifecycle, metrics, sequencing and anomalies

backfill/rebuild.py
    rebuilds downstream state from persisted Bronze

quality/runner.py
    evaluates dataset-level guarantees

dashboard/data.py
    collects existing analytical outputs

dashboard/app.py
    presents those outputs through Streamlit
```

---

## 80. What This Project Demonstrates

The project demonstrates practical understanding of:

```text
event-driven architecture
Kafka topics
partitions
consumer groups
consumer rebalancing
Kafka offsets
manual commits
at-least-once processing
failure boundaries
dead-letter queues
micro-batching
Parquet
Bronze / Curated layering
deduplication
DuckDB
analytical SQL
window functions
schema evolution
compatibility
offline backfill
Data Quality
observability
automated testing
CI
local analytics
```

The key value is not the number of technologies.

It is how those concepts work together.

---

## 81. Fast Refresh Before a Future Interview

If there are only a few minutes available before discussing the project, review these topics:

### Architecture

```text
Producer
→ Kafka
→ Consumer
→ Pydantic
→ MicroBatch
→ Parquet Bronze
→ DuckDB Curated
→ SQL
→ Quality
→ Dashboard
```

### Reliability

```text
persist before commit
+
at-least-once
+
possible Bronze duplicates
+
Curated dedup
```

### DLQ

```text
invalid
→ publish DLQ
→ confirm delivery
→ commit source
```

### Schema Evolution

```text
order_created v1/v2
+
stable normalized schema
+
union_by_name
+
future unsupported → DLQ
```

### Replay

```text
Kafka replay
≠
offline Bronze backfill
```

### Data Quality

```text
Pydantic
= individual event

Data Quality
= persisted dataset guarantees
```

### Dashboard

```text
calculate elsewhere
retrieve in data.py
present in app.py
```

If those ideas are clear, most deeper questions about the project can be reconstructed from them.

---

## 82. Current Scope Boundary

The project is intentionally complete at the local portfolio level.

The final repository should contain:

```text
application code
tests
SQL
scripts
CI
README
setup documentation
technical walkthrough
demo guide
architecture diagrams
```

It should not contain internal development artifacts such as:

```text
daily work reports
learning notes
project-state tracking
sprint planning documents
```

Those documents were useful while building the system, but they are not part of the finished portfolio artifact.

The final repository should present the platform as a completed engineering project rather than as a record of the process used to build it.
