# DAILY REPORT

Last updated: 2026-08-27

## Current Project Status

Project 4 — Real-Time Event-Driven Data Platform

* Sprint 0 — COMPLETE AND VERIFIED
* Sprint 1 — COMPLETE AND VERIFIED
* Sprint 2 — COMPLETE AND VERIFIED
* Sprint 3 — COMPLETE AND VERIFIED
* Sprint 4 — COMPLETE AND VERIFIED
* Sprint 5 — COMPLETE AND VERIFIED
* Sprint 6 — COMPLETE AND VERIFIED
* Sprint 7 — COMPLETE AND VERIFIED
* Sprint 8 — COMPLETE AND VERIFIED
* Sprint 9 — COMPLETE AND VERIFIED
* Sprint 10 — IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED
* Sprint 11 — COMPLETE AND VERIFIED
* Sprint 12 — NOT STARTED
* Sprint 13 — NOT STARTED
* Sprint 14 — NOT STARTED
* Sprint 15 — NOT STARTED

Sprint 10 still has one intentionally deferred Definition of Done item: full schema-evolution / compatibility documentation. This will be completed in Sprint 15 together with the final project documentation.

Current next step:

**Begin Sprint 12 — Replay and Backfill.**

---

# Current System

```text
Producer
↓
Kafka — orders.events.v1
↓
Consumer
↓
version-aware Pydantic validation
↓
normalization
↓
micro-batch
↓
PyArrow / Parquet
↓
data/bronze/order_events/
↓
DuckDB
↓
Curated deduplicated view
↓
Order lifecycle
↓
Metrics / event sequence / anomalies / analytics
```

Invalid events:

```text
ValidationError
↓
orders.events.dlq.v1
↓
confirmed DLQ delivery
↓
source Kafka offset commit
```

Delivery model:

```text
at-least-once ingestion
+
downstream deduplication
```

The project does **not** claim exactly-once delivery.

---

# Important Existing Guarantees

## Sprint 8 — Duplicate Delivery / Deduplication

Bronze intentionally allows duplicate event occurrences.

Duplicate sources include:

* intentionally duplicated producer events
* replay after crash between Parquet publish and Kafka commit

Curated deduplicates using `event_id`.

When multiple occurrences exist, the retained occurrence is selected deterministically by:

```text
ingested_at
→ kafka_partition
→ kafka_offset
```

Duplicate metrics are available.

---

## Sprint 9 — DuckDB Analytics

The project includes version-controlled analytical SQL:

* `sql/order_lifecycle.sql`
* `sql/order_metrics.sql`
* `sql/order_event_sequence.sql`
* `sql/order_anomalies.sql`
* `sql/demo_queries.sql`

Supported analytical behavior includes:

* order lifecycle reconstruction
* lifecycle counters
* business metrics
* event sequencing
* window functions
* anomaly detection
* event-date partition verification

`order_id` includes the generator seed:

```text
order-{seed}-{order_number}
```

This prevents lifecycle collisions between datasets generated with different seeds.

---

# Sprint 10 — Schema Evolution State

Sprint 10 added version-aware contracts.

Supported `order_created` contracts:

### v1

* customer_id
* amount
* currency
* item_count

### v2

Adds:

* `sales_channel`

The change is additive.

Other event types remain v1 because their contracts did not change.

Validation now follows:

```text
schema_version
↓
version contract
↓
event_type
↓
specific Pydantic model
```

Normalization produces a stable downstream schema:

```text
v1 → sales_channel = NULL
v2 → sales_channel = supplied value
```

Historical Bronze files are not rewritten.

DuckDB reads old and new Parquet files using:

```text
union_by_name = true
```

Unsupported future versions follow the existing validation failure / DLQ path.

A Sprint 10 CLI regression found during Sprint 11 was fixed:

`--order-created-version` is now correctly passed from `producer.app` to `run_producer()`.

Full compatibility documentation remains intentionally deferred to Sprint 15.

---

# Sprint 11 — Observability, Tests, CI, and Portability

Status:

**COMPLETE AND VERIFIED**

Sprint 11 objective:

Make the system diagnosable, verifiable, and reproducible from a clean clone.

---

## Observability

Added:

`src/consumer/observability.py`

The consumer now uses lightweight structured JSON logging based on the Python standard library.

Logs contain useful context where relevant, including:

* event
* event_id
* order_id
* event_type
* partition
* offset
* failure_category
* error
* timing information

Important failure categories include:

* validation
* parquet_sink
* kafka_commit
* kafka_consumer
* dlq_publish
* normalization_or_batch
* failure_injection

No external observability stack was added.

No Prometheus, Grafana, distributed tracing, or additional infrastructure is required.

---

## Consumer Metrics

Added lightweight in-process counters:

* consumed_records
* valid_records
* invalid_records
* dlq_records
* batches_flushed
* files_written
* rows_written
* processing_failures

Batch flush logging also records duration.

Important semantic distinction:

A validation failure successfully handled through the DLQ is **not** counted as a system processing failure.

Example:

```text
consumed_records = 1
invalid_records = 1
dlq_records = 1
processing_failures = 0
```

A Parquet sink failure or Kafka commit failure is a processing failure.

---

## Failure-Semantics Tests

Existing failure tests were strengthened to verify observability as well as behavior.

### Parquet sink failure

Verified:

```text
Parquet write fails
↓
Kafka offset is NOT committed
↓
batch remains pending
↓
processing_failures increments
↓
failure_category = parquet_sink
```

### Crash after Parquet publish / before Kafka commit

Verified:

```text
Parquet publish succeeds
↓
rows/files are written
↓
failure injected
↓
Kafka offset is NOT committed
↓
batch is not considered flushed
```

Expected metrics:

```text
rows_written > 0
files_written > 0
batches_flushed = 0
processing_failures = 1
```

This preserves the project's at-least-once failure semantics.

### Bad data / unsupported schema version

Verified:

```text
invalid event
↓
validation failure
↓
DLQ delivery confirmed
↓
source Kafka offset committed
```

Expected metrics include:

```text
invalid_records = 1
dlq_records = 1
processing_failures = 0
```

---

## Observability Unit Tests

Added:

`tests/test_consumer_observability.py`

Tests verify:

* metrics start at zero
* counter snapshots are correct
* structured logs are valid JSON
* expected event context is present
* failure logs contain `failure_category`

---

# Python Portability

Import styles in tests were aligned with production imports.

Preferred imports now use `src/` as the import root:

```python
from contracts...
from producer...
from consumer...
from storage...
```

instead of loading the same source under both:

```text
src.contracts...
contracts...
```

This avoids duplicate Python module/class identities.

`pytest` configuration now knows that packages live under `src/`.

Tests can run using:

```bash
python -m pytest -q
```

without manually setting:

```text
PYTHONPATH=src
```

---

## Editable Project Installation

`pyproject.toml` now supports installing the project itself using setuptools.

The development installation is:

```bash
python -m pip install -e ".[dev]"
```

After installation, runtime commands work without `PYTHONPATH`, including:

```bash
python -m producer.app --help
python -m consumer.app --help
```

---

## Python Setup Script

Added:

`scripts/setup_python.sh`

The script:

1. verifies Python 3.14 availability
2. creates `.venv` when necessary
3. activates the virtual environment
4. installs project + dev dependencies
5. runs the test suite

This provides a reproducible Python bootstrap path for a new checkout.

---

## Dependency Discovery During Clean-Clone Test

A real clean-environment test revealed that DuckDB requires `pytz` when returning timezone-aware timestamp values.

Although the project code does not directly import `pytz`, it is a runtime dependency of the tested DuckDB behavior.

`pytz` was therefore restored and pinned in `pyproject.toml`.

The clean-clone test then passed.

This was a useful portability finding that was hidden by the previously existing local environment.

---

# Kafka Bootstrap

Added:

`scripts/bootstrap_kafka.sh`

The script:

1. starts the Kafka broker with Docker Compose
2. waits until Kafka is actually ready
3. creates `orders.events.v1`
4. ensures it has 3 partitions
5. creates `orders.events.dlq.v1`
6. ensures it has 1 partition
7. describes the topics for verification

Topic creation uses `--if-not-exists`, making the bootstrap safe to rerun.

This removes hidden local setup knowledge.

A new machine no longer needs the user to remember topic-creation commands manually.

---

# Clean-Clone Verification

A separate clean copy of the repository was created and verified.

The clean environment contained no existing:

* `.venv`
* installed project package
* local Python project state
* generated Bronze data

From that environment:

`scripts/setup_python.sh` succeeded.

`scripts/bootstrap_kafka.sh` succeeded after the existing local broker released port 9092.

Runtime imports worked without `PYTHONPATH`.

The complete test suite passed.

Therefore the Sprint 11 portability requirement is verified:

**The project can be recreated from a clean clone using repository-controlled setup.**

---

# CI

Added:

`.github/workflows/tests.yml`

GitHub Actions now runs automatically on:

* push
* pull request

The workflow:

```text
checkout repository
↓
set up Python 3.14
↓
install project + dev dependencies
↓
python -m pytest -q
```

The workflow is currently green.

CI uses only GitHub-hosted infrastructure and requires no paid service, cloud account, Kafka cluster, or secret.

---

# Repository Hygiene

Verified after Sprint 11:

```bash
git status --short
```

Clean.

```bash
git ls-files data
```

No tracked data files.

Secret search found only documentation / `.gitignore` references to the word "secret".

No actual:

* password
* API key
* token
* paid credential

was found.

`data/` remains excluded from Git.

---

# Sprint 11 Definition of Done

### System can be recreated from a clean clone

VERIFIED.

### Test suite proves meaningful behavior

VERIFIED.

The suite covers contracts, generator behavior, storage, deduplication, analytics, schema evolution, DLQ behavior, failure semantics, and observability.

### Logs make failures understandable

VERIFIED.

Structured logs contain useful event/Kafka/failure context.

### CI, if included, uses no paid infrastructure

VERIFIED.

GitHub Actions is enabled and green.

### Repository hygiene

VERIFIED.

No generated data, credentials, or paid-service requirements are tracked.

---

# Sprint 11 Result

**Sprint 11 — COMPLETE AND VERIFIED**

The major improvement is:

```text
Before Sprint 11:
the system worked

After Sprint 11:
the system works
+
failures are diagnosable
+
behavior is automatically verified
+
the project can be recreated from a clean environment
+
tests run automatically on GitHub
```

---

# Updated Roadmap

## Sprint 12 — Replay and Backfill

NOT STARTED.

Direction:

```text
existing Bronze Parquet
↓
offline replay / backfill
↓
rebuild downstream analytical state
```

Core requirements:

* Bronze remains immutable
* source events are not regenerated
* Kafka replay is not required by default
* repeated rebuild is deterministic
* repeated rebuild does not accumulate derived duplicates

Do not begin implementation before rereading the exact Sprint 12 scope and Definition of Done from `PROJECT_MASTER_GUIDE.md`.

---

## Sprint 13 — Data Quality

NOT STARTED.

Will add dataset-level quality checks beyond Pydantic validation.

---

## Sprint 14 — Local Analytics Dashboard

NOT STARTED.

Will expose existing DuckDB analytics through a lightweight local UI without duplicating business logic.

---

## Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

NOT STARTED.

Final documentation sprint.

Will include:

* README
* architecture
* setup
* failure semantics
* schema evolution / compatibility
* replay/backfill
* data quality
* dashboard usage
* reproducible demo
* portfolio presentation
* interview preparation

Sprint 10 may be relabeled fully COMPLETE AND VERIFIED after its deferred compatibility documentation is completed here.

---

# Next Conversation

Before starting Sprint 12:

1. Inspect the actual latest repository / ZIP.
2. Read `PROJECT_MASTER_GUIDE.md` completely.
3. Read `LEARNING_PROFILE.md`.
4. Read `PROJECT_STATE.md`.
5. Read this `DAILY_REPORT.md`.
6. Confirm Sprint 0–9 COMPLETE AND VERIFIED.
7. Confirm Sprint 10 IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED with documentation deferred to Sprint 15.
8. Confirm Sprint 11 COMPLETE AND VERIFIED.
9. Read the exact Sprint 12 scope and Definition of Done from the Master Guide.
10. Inspect the existing Bronze / Curated / DuckDB implementation before proposing replay/backfill code.

Do not repeat verification for completed sprints unless repository inspection reveals a real regression.

Do not jump ahead to Sprint 13–15 while implementing Sprint 12.
