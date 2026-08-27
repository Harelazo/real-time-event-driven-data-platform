# PROJECT STATE

Last updated: 2026-08-27

# Project

**Project 4 — Real-Time Event-Driven Data Platform**

Current phase:

**Sprint 11 COMPLETE AND VERIFIED**

Next:

**Sprint 12 — Replay and Backfill**

---

# Sprint Status

| Sprint                                                        | Status                                         |
| ------------------------------------------------------------- | ---------------------------------------------- |
| Sprint 0 — Environment and Project Foundation                 | COMPLETE AND VERIFIED                          |
| Sprint 1 — Kafka Fundamentals and Local Broker                | COMPLETE AND VERIFIED                          |
| Sprint 2 — Versioned Event Contracts                          | COMPLETE AND VERIFIED                          |
| Sprint 3 — Deterministic Producer                             | COMPLETE AND VERIFIED                          |
| Sprint 4 — Partitions, Keys, and Consumer Groups              | COMPLETE AND VERIFIED                          |
| Sprint 5 — Manual Offsets and At-Least-Once Semantics         | COMPLETE AND VERIFIED                          |
| Sprint 6 — Validation and DLQ                                 | COMPLETE AND VERIFIED                          |
| Sprint 7 — Micro-Batching and Parquet Bronze                  | COMPLETE AND VERIFIED                          |
| Sprint 8 — Duplicate Delivery and Deduplication               | COMPLETE AND VERIFIED                          |
| Sprint 9 — DuckDB Analytics                                   | COMPLETE AND VERIFIED                          |
| Sprint 10 — Schema Evolution                                  | IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED |
| Sprint 11 — Observability, Tests, CI, and Portability         | COMPLETE AND VERIFIED                          |
| Sprint 12 — Replay and Backfill                               | NOT STARTED                                    |
| Sprint 13 — Data Quality                                      | NOT STARTED                                    |
| Sprint 14 — Local Analytics Dashboard                         | NOT STARTED                                    |
| Sprint 15 — Portfolio Finish, Demo, and Interview Preparation | NOT STARTED                                    |

## Important Sprint 10 Status Note

Sprint 10 implementation and technical behavior are verified.

One Definition of Done item remains intentionally deferred:

**full schema-evolution / compatibility documentation**

This will be completed as part of Sprint 15 together with the final project documentation.

Do not reopen Sprint 10 implementation unless a real regression is discovered.

---

# Current Architecture

```text
Deterministic Producer
↓
Kafka — orders.events.v1
↓
Consumer
↓
version-aware Pydantic validation
↓
normalization
↓
micro-batching
↓
PyArrow
↓
Parquet Bronze
↓
data/bronze/order_events/
↓
DuckDB
↓
Curated deduplicated view
↓
Order lifecycle reconstruction
↓
Metrics / sequences / anomalies / analytics
```

Invalid data:

```text
ValidationError
↓
orders.events.dlq.v1
↓
confirmed DLQ delivery
↓
source Kafka offset commit
```

---

# Delivery Semantics

The project implements:

```text
at-least-once ingestion
+
downstream deduplication
```

The project does **not** claim exactly-once delivery.

Source Kafka offsets are committed only after the relevant durable outcome succeeds.

For valid events:

```text
Kafka record
↓
validation
↓
normalization
↓
batch
↓
Parquet publish
↓
Kafka offset commit
```

For invalid events:

```text
Kafka record
↓
validation fails
↓
DLQ publish confirmed
↓
source Kafka offset commit
```

A crash after Parquet publish but before Kafka commit can cause the same source event to be processed again.

This duplicate occurrence is expected under at-least-once semantics.

Bronze therefore allows duplicates.

Curated removes them deterministically.

---

# Kafka State

Main topic:

```text
orders.events.v1
```

Partitions:

```text
3
```

DLQ topic:

```text
orders.events.dlq.v1
```

Partitions:

```text
1
```

Record key:

```text
order_id
```

This preserves partition affinity for events belonging to the same order.

---

# Event Contracts

Contracts are implemented with strict Pydantic models.

Core event types:

* `order_created`
* `payment_completed`
* `order_cancelled`
* `order_shipped`

Unexpected fields are rejected.

Invalid field types and invalid values are rejected predictably.

The common event envelope includes:

* event_id
* event_type
* schema_version
* occurred_at
* order_id

---

# Schema Evolution

Validation is version-aware.

Conceptually:

```text
schema_version
↓
version contract
↓
event_type
↓
specific Pydantic model
```

## order_created v1

Payload includes:

* customer_id
* amount
* currency
* item_count

## order_created v2

Adds:

* sales_channel

This is an additive schema change.

Other event types remain v1 because their contracts have not changed.

---

# Stable Downstream Schema

Normalization hides version branching from downstream analytics.

For `order_created`:

```text
v1
→ sales_channel = NULL

v2
→ sales_channel = supplied value
```

`PARQUET_SCHEMA` contains `sales_channel`.

Historical Bronze files are not rewritten.

DuckDB reads historical and new files together using:

```text
union_by_name = true
```

Therefore missing columns in historical files become `NULL`.

Unsupported future schema versions fail validation and follow the DLQ path.

---

# Producer

Important files:

```text
src/producer/app.py
src/producer/generator.py
```

The producer supports deterministic generation using a seed.

Important properties:

* deterministic event generation
* coherent order lifecycles
* deterministic event IDs
* deterministic order IDs
* Kafka key = `order_id`
* delivery acknowledgement handling
* configurable generation rate
* intentional duplicate generation
* configurable `order_created` v1/v2 generation

Order IDs include the seed:

```text
order-{seed}-{order_number}
```

This prevents order lifecycle collisions between independently generated datasets.

Producer CLI supports:

```text
--event-count
--seed
--generation-rate
--duplicate-first-event
--order-created-version {1,2}
```

A Sprint 10 CLI regression discovered during Sprint 11 was fixed so `--order-created-version` is correctly passed into producer execution.

---

# Consumer

Important files:

```text
src/consumer/app.py
src/consumer/batch.py
src/consumer/observability.py
```

The consumer currently handles:

* Kafka subscription
* consumer-group rebalancing
* manual offset commits
* version-aware validation
* DLQ routing
* normalization
* micro-batching
* Parquet publishing
* failure injection
* structured logging
* lightweight metrics

Automatic Kafka offset commits are disabled.

---

# DLQ

Topic:

```text
orders.events.dlq.v1
```

A DLQ record contains:

* original payload
* validation error
* source topic
* source partition
* source offset
* failure timestamp

Important guarantee:

```text
DLQ publish must be confirmed
before
source Kafka offset commit
```

If DLQ delivery fails, the source record is not committed.

---

# Micro-Batching

Default limits:

```text
MAX_BATCH_RECORDS = 100
MAX_BATCH_WAIT_SECONDS = 5.0
```

A batch tracks:

* normalized rows
* Kafka topic
* partition
* offset
* next commit positions

Offsets are committed only after successful Parquet publishing.

---

# Bronze Storage

Storage format:

```text
Parquet
```

Storage layer:

```text
PyArrow
```

Path:

```text
data/bronze/order_events/
```

Partitioning includes:

```text
event_date
```

Bronze is intentionally treated as an immutable raw analytical history.

Bronze duplicates are allowed.

Future replay/backfill work must not mutate or rewrite historical Bronze by default.

---

# Duplicate Semantics

Duplicate sources include:

## Producer duplicate

Same logical event intentionally published more than once.

## Replay duplicate

Possible when:

```text
Parquet publish succeeds
↓
process crashes
↓
Kafka commit never happens
↓
same source record is processed again
```

Deduplication key:

```text
event_id
```

When multiple occurrences exist, Curated retains the deterministic first occurrence according to:

```text
ingested_at
→ kafka_partition
→ kafka_offset
```

Duplicate metrics expose:

* raw count
* unique event count
* duplicate count

---

# DuckDB / Curated Layer

Important implementation:

```text
src/curated/dedup.py
```

Curated is built from Bronze Parquet.

DuckDB reads Parquet directly.

The Curated layer provides a stable deduplicated analytical view without rewriting Bronze.

---

# Analytics

Version-controlled SQL:

```text
sql/order_lifecycle.sql
sql/order_metrics.sql
sql/order_event_sequence.sql
sql/order_anomalies.sql
sql/demo_queries.sql
```

Implemented analytical capabilities include:

* order lifecycle reconstruction
* event counts
* lifecycle counts
* business metrics
* event sequencing
* window functions
* anomaly detection
* duplicate metrics
* event-date partition verification

Analytics operate on the deduplicated downstream representation rather than raw duplicate Bronze occurrences when appropriate.

---

# Observability

Sprint 11 added:

```text
src/consumer/observability.py
```

Observability is intentionally lightweight and uses the Python standard library.

No Prometheus, Grafana, distributed tracing system, or external monitoring infrastructure is used.

## Structured Logs

Runtime logs use structured JSON.

Context is included where relevant:

* event
* event_id
* order_id
* event_type
* partition
* offset
* failure_category
* error
* duration

Important failure categories include:

* validation
* parquet_sink
* kafka_commit
* kafka_consumer
* dlq_publish
* normalization_or_batch
* failure_injection

---

# Consumer Metrics

Current counters:

* consumed_records
* valid_records
* invalid_records
* dlq_records
* batches_flushed
* files_written
* rows_written
* processing_failures

Important interpretation:

A bad source event that is successfully handled through the DLQ is not a system processing failure.

Example:

```text
consumed_records = 1
invalid_records = 1
dlq_records = 1
processing_failures = 0
```

A Parquet failure, Kafka commit failure, or similar infrastructure/processing failure increments `processing_failures`.

Batch flush duration is also logged.

---

# Failure Injection / Failure Semantics

The consumer supports controlled failure modes used for testing and learning:

* crash before processing
* crash after processing
* crash after commit
* crash after Parquet publish and before Kafka commit

The most important current failure scenario is:

```text
Parquet publish ✅
↓
crash
↓
Kafka commit ❌
↓
record is replayed later
↓
possible Bronze duplicate
↓
Curated dedup removes duplicate
```

This behavior is intentional and verified.

---

# Automated Tests

The test suite currently covers meaningful system behavior including:

* event contracts
* invalid contract behavior
* deterministic generator behavior
* producer behavior
* consumer behavior
* schema evolution
* mixed v1/v2 processing
* unsupported future versions
* DLQ semantics
* Parquet publishing
* write failure behavior
* crash-after-publish behavior
* deduplication
* DuckDB lifecycle reconstruction
* analytics
* observability counters
* structured log content
* failure-category logging

Current full suite is green.

Normal test command:

```bash
python -m pytest -q
```

Manual `PYTHONPATH=src` is no longer required for pytest.

---

# Import Identity / Packaging

Imports were aligned so `src/` acts as the package root.

Preferred style:

```python
from contracts...
from producer...
from consumer...
from storage...
```

Avoid mixing this with:

```python
from src.contracts...
```

Loading the same source through different module names can create duplicate Python class identities and break checks such as `isinstance()`.

This issue was discovered during Sprint 10 and addressed as part of Sprint 11 portability work.

---

# Python Environment / Packaging

Python requirement:

```text
>=3.14,<3.15
```

Core dependencies are declared and pinned in:

```text
pyproject.toml
```

The project supports editable installation:

```bash
python -m pip install -e ".[dev]"
```

After installation, modules can run directly:

```bash
python -m producer.app
python -m consumer.app
```

without manually setting `PYTHONPATH`.

---

# Setup Automation

## Python

Script:

```text
scripts/setup_python.sh
```

Responsibilities:

* verify Python 3.14
* create `.venv` when needed
* activate the virtual environment
* install project + development dependencies
* run the test suite

## Kafka

Script:

```text
scripts/bootstrap_kafka.sh
```

Responsibilities:

* start Kafka
* wait until the broker is ready
* create the main event topic if missing
* create the DLQ topic if missing
* verify topic configuration

Topic creation is idempotent through `--if-not-exists`.

---

# Clean-Clone Verification

Sprint 11 included a real clean-environment verification.

A clean project copy was created without relying on the existing `.venv` or previous local project state.

Verified:

```text
clean project
↓
scripts/setup_python.sh
↓
new virtual environment
↓
dependencies installed
↓
project installed
↓
tests pass
```

Kafka bootstrap was also verified from the clean project after port `9092` was made available.

Producer and Consumer imports worked without `PYTHONPATH`.

This satisfies the Sprint 11 portability requirement.

---

# Dependency Note

During clean-clone testing, DuckDB timestamp behavior exposed a hidden runtime dependency on:

```text
pytz
```

The dependency was restored and pinned in `pyproject.toml`.

This issue was not visible in the older local environment because `pytz` was already installed there.

The clean-clone verification passed after the dependency was restored.

---

# CI

Workflow:

```text
.github/workflows/tests.yml
```

GitHub Actions runs on:

* push
* pull request

Pipeline:

```text
checkout
↓
Python 3.14
↓
install project + dev dependencies
↓
pytest
```

The workflow is currently green.

CI requires:

* no Kafka service
* no cloud account
* no paid infrastructure
* no secret credentials

---

# Repository Hygiene

Verified after Sprint 11:

* Git working tree clean
* `data/` not tracked
* generated data excluded from Git
* no real passwords
* no API keys
* no authentication tokens
* no paid credentials
* no paid service required for the core project

---

# Current Zero-Cost Constraints

Continue to avoid adding these unless a future Master Guide sprint explicitly requires them or a real technical need appears:

* Schema Registry
* Kafka transactions
* exactly-once claims
* S3
* MinIO
* Iceberg
* Delta Lake
* Spark
* dbt
* Airflow
* Kubernetes
* cloud services
* Prometheus / Grafana
* heavy benchmarking infrastructure

The project remains intentionally local and zero-cost.

---

# Current Important Files

```text
PROJECT_MASTER_GUIDE.md

bull.md/
    LEARNING_PROFILE.md
    PROJECT_STATE.md
    DAILY_REPORT.md

src/
    contracts/
        events.py

    producer/
        app.py
        generator.py

    consumer/
        app.py
        batch.py
        observability.py

    storage/
        parquet_sink.py

    curated/
        dedup.py

sql/
    order_lifecycle.sql
    order_metrics.sql
    order_event_sequence.sql
    order_anomalies.sql
    demo_queries.sql

scripts/
    setup_python.sh
    bootstrap_kafka.sh

tests/
    test_event_contracts.py
    test_producer_generator.py
    test_producer_app.py
    test_parquet_sink.py
    test_curated_dedup.py
    test_analytics.py
    test_consumer_schema_evolution.py
    test_consumer_observability.py

.github/
    workflows/
        tests.yml

docker-compose.yml
pyproject.toml
```

---

# Sprint 11 Final State

Sprint 11 Definition of Done:

## System can be recreated from a clean clone

**VERIFIED**

## Test suite proves meaningful behavior

**VERIFIED**

## Logs make failures understandable

**VERIFIED**

## CI, if included, uses no paid infrastructure

**VERIFIED**

## Repository hygiene

**VERIFIED**

Final status:

# Sprint 11 — COMPLETE AND VERIFIED

---

# Next Sprint

# Sprint 12 — Replay and Backfill

Status:

**NOT STARTED**

High-level direction:

```text
existing Bronze Parquet
↓
offline replay / backfill
↓
rebuild downstream analytical state
```

The exact Sprint 12 scope and Definition of Done must be reread from `PROJECT_MASTER_GUIDE.md` before implementation.

Expected principles already established:

* use existing Bronze as the source
* do not regenerate source events
* Kafka replay is not the default approach
* Bronze remains immutable
* rebuilds must be deterministic
* repeated rebuilds must not accumulate derived duplicates

Do not begin Sprint 13 Data Quality work during Sprint 12.

---

# Remaining Roadmap

## Sprint 12 — Replay and Backfill

Rebuild downstream analytical state from existing Bronze data.

## Sprint 13 — Data Quality

Add dataset-level and lifecycle/business quality checks beyond Pydantic validation.

## Sprint 14 — Local Analytics Dashboard

Expose existing DuckDB / version-controlled SQL through a lightweight local dashboard.

## Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

Final documentation and portfolio sprint.

Will close:

* README
* architecture documentation
* complete setup instructions
* failure semantics
* schema evolution / compatibility documentation
* replay/backfill documentation
* data-quality documentation
* dashboard usage
* reproducible demo
* portfolio presentation
* interview preparation

Sprint 10 can become fully COMPLETE AND VERIFIED once its deferred compatibility documentation is completed during Sprint 15.

---

# Rules for the Next Conversation

Before beginning Sprint 12:

1. Inspect the latest repository / ZIP in full.
2. Read `PROJECT_MASTER_GUIDE.md`.
3. Read `LEARNING_PROFILE.md`.
4. Read `PROJECT_STATE.md`.
5. Read `DAILY_REPORT.md`.
6. Verify actual repository state before proposing code.
7. Read the exact Sprint 12 scope and Definition of Done.
8. Inspect the existing Bronze, Curated, DuckDB, and analytics implementation.
9. Teach the replay/backfill mental model before implementation.
10. Do not repeat Sprint 0–11 verification unless an actual regression is found.
11. Do not jump ahead to Data Quality or Dashboard work.
