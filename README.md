# Real-Time Event-Driven Data Platform

A portfolio-grade event-driven data engineering project that generates deterministic order lifecycle events, streams them through Apache Kafka, validates and persists them to Parquet, builds deduplicated analytical views with DuckDB, supports schema evolution and offline replay, runs dataset-level data-quality checks, and exposes the results through a local Streamlit dashboard.

The project is designed to demonstrate practical data engineering concepts including event-driven architecture, Kafka partitioning and consumer groups, at-least-once processing, failure recovery, dead-letter queues, micro-batching, Parquet storage, downstream deduplication, schema evolution, analytical SQL, offline backfill, data quality, observability, automated testing, CI, and local analytics.

---

## Project Overview

The main streaming pipeline processes order events through the following flow:

```text
Deterministic Producer
        ↓
Apache Kafka
orders.events.v1
        ↓
Consumer Group
        ↓
Version-Aware Pydantic Validation
        ↓
Normalization
        ↓
Micro-Batching
        ↓
PyArrow / Parquet
        ↓
Bronze Layer
        ↓
DuckDB
        ↓
Curated Deduplicated View
        ↓
Lifecycle / Metrics / Sequence / Anomalies
        ↓
Data Quality
        ↓
Local Streamlit Dashboard
```

### Event & Data Flow

![Event and Data Flow](docs/diagrams/event-data-flow.png)

Invalid or unsupported events follow a separate path:

```text
Invalid / Unsupported Event
        ↓
ValidationError
        ↓
orders.events.dlq.v1
        ↓
Confirmed DLQ Delivery
        ↓
Source Kafka Offset Commit
```

Existing Bronze data can also rebuild downstream analytical state without Kafka:

```text
Existing Bronze Parquet
        ↓
Offline Rebuild / Backfill
        ↓
Curated Deduplication
        ↓
Existing DuckDB SQL
        ↓
Lifecycle / Metrics / Anomalies
```

The project intentionally uses:

```text
at-least-once ingestion
+
possible duplicate Bronze rows
+
deterministic downstream deduplication
```

It does **not** claim exactly-once processing.

---
## Architecture
![System Architecture](docs/diagrams/architecture.png)


The platform separates event generation, transport, validation, storage, analytical transformation, quality checks, and presentation.

Important design characteristics:

* deterministic event generation using seeds
* Kafka topic with multiple partitions
* `order_id` used as the Kafka message key
* multiple consumers can share one consumer group
* automatic Kafka offset commits are disabled
* valid events are persisted before source offsets are committed
* invalid or unsupported events are routed to a DLQ
* Bronze deliberately preserves possible duplicate occurrences
* Curated data deduplicates by logical `event_id`
* Parquet is written in micro-batches rather than one file per event
* historical Parquet files are not rewritten during schema evolution
* DuckDB reads historical and newer Parquet schemas together
* analytical logic remains in version-controlled SQL
* existing Bronze can rebuild downstream analytical state offline
* dataset-level Data Quality checks complement event-level validation
* the dashboard consumes existing analytical results rather than duplicating business logic

For a deeper technical explanation:

[Project Walkthrough](docs/PROJECT_WALKTHROUGH.md)

---

## Event Model

The project simulates an order lifecycle using four event types:

```text
order_created
payment_completed
order_cancelled
order_shipped
```

Each event contains a common envelope including:

```text
event_id
event_type
schema_version
occurred_at
order_id
payload
```

Generated order lifecycles are coherent.

Typical successful lifecycle:

```text
order_created
        ↓
payment_completed
        ↓
order_shipped
```

An alternative lifecycle may end with:

```text
order_created
        ↓
order_cancelled
```

The producer uses a seed so the generated event stream is reproducible.

Example:

```bash
python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 10
```

---

## Kafka Design

The main topic is:

```text
orders.events.v1
```

The final local setup creates it with:

```text
3 partitions
```

The DLQ topic is:

```text
orders.events.dlq.v1
```

with:

```text
1 partition
```

Producer messages use:

```text
key = order_id
```

This means events for the same order are consistently routed according to the Kafka key-partitioning strategy while different orders can be distributed across partitions.

Two consumers using the same consumer group can divide partition ownership between them.

---

## Delivery and Failure Semantics

The consumer disables automatic offset commits:

```text
enable.auto.commit = false
```

For valid records, the important ordering is:

```text
consume Kafka records
        ↓
validate
        ↓
normalize
        ↓
build micro-batch
        ↓
publish Parquet
        ↓
commit Kafka offsets
```

The offset is therefore not intentionally committed before the corresponding batch has been successfully published.

### Why Duplicates Can Exist

A failure can occur after Parquet has been published but before the Kafka offset has been committed:

```text
Parquet publish succeeds
        ↓
process crashes
        ↓
Kafka offset was not committed
        ↓
record is replayed
        ↓
same logical event may exist twice in Bronze
```

This is expected under the project's at-least-once design.

The project intentionally prefers:

```text
possible duplicate
```

over:

```text
silent loss of unique logical data
```

The duplicate is handled downstream rather than hidden at ingestion time.

---

### Failure and Replay Flow

![At-Least-Once Failure and Replay Flow](docs/diagrams/failure-replay-flow.png)


## Dead-Letter Queue

Events that fail contract validation, including unsupported schema versions, are routed to:

```text
orders.events.dlq.v1
```

The DLQ record preserves:

* original payload
* validation error
* source topic
* source partition
* source offset
* failure timestamp

For poison records, the consumer confirms successful DLQ publication before committing the corresponding source Kafka message.

This prevents an invalid event from permanently blocking normal processing while still preserving enough information for investigation.

---

## Bronze Storage

Validated events are normalized and written to:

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
            └── ...
```

Kafka metadata is preserved with each persisted record:

```text
kafka_topic
kafka_partition
kafka_offset
ingested_at
```

Bronze is intentionally not deduplicated.

Possible duplicate occurrences may result from:

* intentional dirty-data generation
* replay after a crash
* another replay of the same source record

This behavior is measured rather than hidden.

Generated data is ignored by Git and is recreated locally.

---

## Micro-Batching and Parquet

The consumer buffers records using a bounded micro-batch.

Current thresholds are:

```text
maximum records: 100
maximum wait:    5 seconds
```

A batch is flushed when one of those limits is reached.

Parquet files are first written outside the published dataset and then moved to their final location.

This avoids treating incomplete temporary output as a successfully published Bronze file.

The project deliberately avoids:

```text
one event
→ one Parquet file
```

because that would create an inefficient small-file design.

---

## Curated Deduplication

DuckDB exposes two important analytical views:

```text
bronze_order_events
curated_order_events
```

Bronze may contain several physical occurrences of one event.

Curated keeps one logical event per:

```text
event_id
```

When duplicate occurrences exist, the retained row is selected deterministically using:

```text
ingested_at
→ kafka_partition
→ kafka_offset
```

This creates a clear distinction:

```text
Bronze
= persisted ingestion history

Curated
= deduplicated analytical representation
```

---

## Schema Evolution

The project demonstrates a small schema evolution for:

```text
order_created
```

### Version 1

Contains fields such as:

```text
customer_id
amount
currency
item_count
```

### Version 2

Adds:

```text
sales_channel
```

The consumer performs version-aware Pydantic validation.

Both versions are normalized into the same stable downstream Parquet schema.

For a v1 event:

```text
sales_channel = NULL
```

For a v2 event:

```text
sales_channel = populated value
```

Historical Bronze files are intentionally not rewritten when the new field is introduced.

DuckDB reads compatible historical and newer files using:

```text
union_by_name = true
```

An unsupported future schema version does not silently enter the analytical dataset.

It fails validation and is routed to the DLQ.

### Compatibility Model

Within this project, a compatible evolution is a change that can coexist with historical data while preserving the existing downstream meaning.

The demonstrated v2 change is additive:

```text
v1
+
optional downstream field
=
stable normalized analytical schema
```

The project does not attempt to provide a general-purpose schema registry or automated compatibility platform.

The compatibility rules are intentionally scoped to the event versions implemented in this repository.

---

## DuckDB Analytics

DuckDB queries the Parquet dataset directly.

The analytical SQL is version controlled under:

```text
sql/
```

The project includes:

```text
order_lifecycle.sql
order_metrics.sql
order_event_sequence.sql
order_anomalies.sql
demo_queries.sql
```

The analytical layer provides capabilities including:

* order lifecycle reconstruction
* paid-order counts
* cancelled-order counts
* shipped-order counts
* payment completion rate
* cancellation rate
* creation-to-payment latency
* creation-to-shipment latency
* event sequencing
* duplicate measurement
* lifecycle anomaly detection
* date-partition filtering

Examples of detected anomalies include:

```text
first_event_is_not_order_created
shipment_without_prior_payment
shipment_after_cancellation
```

---

## Offline Replay / Backfill

![Offline Replay and Backfill Flow](docs/diagrams/offline-backfill-flow.png)


The project supports rebuilding downstream analytical state from already persisted Bronze Parquet.

This path does not require Kafka by default.

Full rebuild:

```bash
python -m backfill.app
```

Bounded rebuild for one event date:

```bash
python -m backfill.app \
  --event-date 2026-01-01
```

The rebuild reuses:

```text
existing Bronze
+
existing Curated deduplication
+
existing analytical SQL
```

It does not create a second copy of the transformation logic.

Important guarantees:

* Bronze remains unchanged
* rebuilds are deterministic
* repeated rebuilds do not accumulate derived duplicate state
* Kafka is not required for the offline analytical rebuild

This is different from Kafka replay:

```text
Kafka replay
= consume source messages again

Offline backfill
= rebuild downstream state from persisted Bronze
```

---

## Data Quality

Pydantic validation and Data Quality solve different problems.

```text
Pydantic
= is this individual event structurally valid?

Data Quality
= does the persisted dataset still satisfy expected guarantees?
```

The project runs nine named dataset-level checks across Bronze, Curated, and lifecycle behavior.

Checks cover areas including:

* required Bronze identity and Kafka metadata
* supported persisted schema versions
* consistency between `event_date` and `occurred_at`
* valid `order_created` business values
* Bronze duplicate measurement
* Curated `event_id` uniqueness
* correct first lifecycle event
* payment before shipment
* no shipment after cancellation

Run the quality report with:

```bash
python -m quality.app
```

Each check returns:

```text
check_name
status
observed
expected
details
```

Supported statuses are:

```text
PASS
WARN
FAIL
```

An important layer-specific rule is:

```text
duplicate event_id in Bronze
→ WARN
```

because duplicates are possible under at-least-once ingestion.

But:

```text
duplicate event_id in Curated
→ FAIL
```

because Curated is expected to contain one logical row per event.

---

## Local Analytics Dashboard

The project includes a zero-cost local Streamlit dashboard.

Launch it with:

```bash
streamlit run src/dashboard/app.py
```

The dashboard uses:

```text
existing Bronze
        ↓
existing rebuild path
        ↓
existing Curated + DuckDB SQL
        ↓
existing Data Quality
        ↓
dashboard data adapter
        ↓
Streamlit UI
```

The UI does not reimplement analytical definitions.

It retrieves results calculated by the existing data layers.

The dashboard displays:

### Overview

* Total Orders
* Payment Rate
* Cancellation Rate
* Bronze Duplicates

### Lifecycle

* Paid Orders
* Cancelled Orders
* Shipped Orders
* Unique Events
* Average Creation → Payment
* Average Creation → Shipment

### Additional Views

* duplicate metrics
* schema-version counts
* detected anomalies
* Data Quality status
* PASS / WARN / FAIL counts
* full quality-check table

The sidebar supports:

```text
All dates
```

or:

```text
Specific date
```

The date filter changes the data scope while keeping metric definitions unchanged.

---

## Observability

The consumer emits structured JSON logs with operational context.

Log records may include:

* event ID
* order ID
* event type
* schema version
* partition
* offset
* failure category
* processing stage
* timings

Consumer counters include:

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

Failure injection options are included so important processing boundaries can be demonstrated and tested explicitly.

---

## Technology Stack

| Area                   | Technology       |
| ---------------------- | ---------------- |
| Language               | Python 3.14      |
| Event Streaming        | Apache Kafka 4.3.1 |
| Kafka Client           | confluent-kafka  |
| Contracts / Validation | Pydantic         |
| Columnar Storage       | Apache Parquet   |
| Parquet Writer         | PyArrow          |
| Analytics              | DuckDB           |
| Dashboard              | Streamlit        |
| Testing                | pytest           |
| CI                     | GitHub Actions   |
| Local Infrastructure   | Docker Compose   |
| Version Control        | Git / GitHub     |

---

## Project Structure

```text
real-time-event-driven-data-platform/
│
├── .github/
│   └── workflows/
│       └── tests.yml
│
├── docs/
│   ├── DEMO_GUIDE.md
│   ├── PROJECT_WALKTHROUGH.md
│   ├── SETUP_GUIDE_EN.md
│   ├── SETUP_GUIDE_HE.md
│   │
│   └── diagrams/
│       ├── architecture.png
│       ├── event-data-flow.png
│       ├── failure-replay-flow.png
│       └── offline-backfill-flow.png
│
├── scripts/
│   ├── bootstrap_kafka.sh
│   └── setup_python.sh
│
├── sql/
│   ├── demo_queries.sql
│   ├── order_anomalies.sql
│   ├── order_event_sequence.sql
│   ├── order_lifecycle.sql
│   └── order_metrics.sql
│
├── src/
│   ├── backfill/
│   ├── consumer/
│   ├── contracts/
│   ├── curated/
│   ├── dashboard/
│   ├── producer/
│   ├── quality/
│   └── storage/
│
├── tests/
│
├── .gitignore
├── docker-compose.yml
├── pyproject.toml
└── README.md
```

Generated local data under:

```text
data/
```

is intentionally excluded from version control.

---

## Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/Harelazo/real-time-event-driven-data-platform.git
cd real-time-event-driven-data-platform
```

### 2. Prepare Python

The project requires:

```text
Python 3.14
```

The provided setup script creates the virtual environment, installs the project and development dependencies, and runs the automated test suite:

```bash
bash scripts/setup_python.sh
```

Activate the environment:

```bash
source .venv/bin/activate
```

### 3. Start Kafka and Create Topics

Docker Desktop must be running.

Then execute:

```bash
bash scripts/bootstrap_kafka.sh
```

This starts the local Kafka broker and creates the required topics when they do not already exist.

The expected clean-environment topic configuration is:

```text
orders.events.v1
→ 3 partitions

orders.events.dlq.v1
→ 1 partition
```

The script also prints the resulting topic descriptions so the local configuration can be inspected.

### 4. Start a Consumer

Start the consumer **before** producing demo events because the default consumer configuration begins from the latest available offset for a new group.

```bash
python -m consumer.app \
  --client-id consumer-1 \
  --group-id portfolio-demo
```

### 5. Optionally Start a Second Consumer

In another terminal:

```bash
source .venv/bin/activate

python -m consumer.app \
  --client-id consumer-2 \
  --group-id portfolio-demo
```

Both consumers use the same group ID and can divide partition ownership.

### 6. Produce Events

In another terminal:

```bash
source .venv/bin/activate

python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 10
```

The consumer writes the validated stream into local Bronze Parquet.

### 7. Run Data Quality

After Bronze data exists:

```bash
python -m quality.app
```

### 8. Rebuild Analytics Offline

```bash
python -m backfill.app
```

### 9. Open the Dashboard

```bash
streamlit run src/dashboard/app.py
```

For complete fresh-machine instructions:

**English:**
[Setup Guide — English](docs/SETUP_GUIDE_EN.md)

**עברית:**
[מדריך התקנה והרצה — עברית](docs/SETUP_GUIDE_HE.md)

---

## Useful Producer Modes

### Deterministic Run

```bash
python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 0
```

### Intentional Duplicate

```bash
python -m producer.app \
  --event-count 20 \
  --seed 43 \
  --generation-rate 0 \
  --duplicate-first-event
```

This intentionally sends the first logical event twice so Bronze-vs-Curated duplicate behavior can be demonstrated.

### Schema Version 2

```bash
python -m producer.app \
  --event-count 20 \
  --seed 44 \
  --generation-rate 0 \
  --order-created-version 2
```

This generates `order_created` v2 events containing `sales_channel`.

---

## Testing

The project contains:

```text
51 automated tests
```

Run the full suite with:

```bash
python -m pytest -q
```

The suite covers areas including:

* event contracts
* deterministic event generation
* producer duplicate behavior
* Parquet publishing
* micro-batch offset tracking
* sink-failure behavior
* crash-after-publish behavior
* Bronze and Curated deduplication
* analytical SQL
* anomaly detection
* mixed schema versions
* unsupported future schema handling
* observability
* offline rebuild / backfill
* Data Quality
* dashboard data integration

The automated tests intentionally use deterministic local test data and test doubles where appropriate.

The final Kafka behavior is also designed to be demonstrated against the real local Kafka broker during the project demo.

---

## GitHub Actions CI

The workflow is located at:

```text
.github/workflows/tests.yml
```

CI runs on:

```text
push
pull_request
```

The workflow performs:

```text
checkout
→ Python 3.14
→ editable project installation
→ full pytest suite
```

The project can therefore be imported and tested without requiring:

```text
PYTHONPATH=src
```

No paid cloud infrastructure is required.

---

## Important Design Decisions

Several characteristics of the project are intentional engineering decisions rather than missing features.

### At-Least-Once Instead of Exactly-Once

The project demonstrates the consequences of at-least-once processing explicitly.

A successful Parquet write followed by a crash before Kafka commit can create a duplicate on replay.

Rather than falsely presenting this as exactly-once, the platform preserves the Bronze occurrence and removes logical duplication downstream.

### Deduplication Belongs Downstream

Bronze is an ingestion-history layer.

Curated is the analytical representation.

Keeping these responsibilities separate makes duplicate behavior visible and measurable.

### Stable Normalized Schema

Event contracts may evolve while downstream analytics need a predictable shape.

The normalization layer therefore maps supported event versions into one stable Parquet schema.

### Do Not Rewrite Historical Bronze

Introducing a new compatible field does not trigger a rewrite of historical Parquet files.

DuckDB's name-based schema union allows supported historical and newer files to coexist.

### Reuse Transformations During Backfill

Offline backfill calls the same Curated and SQL logic used by the rest of the project.

There is no separate "backfill transformation pipeline" to drift away from normal analytical behavior.

### Keep Analytics Out of the Dashboard

Metric definitions remain in DuckDB and version-controlled SQL.

The Streamlit application presents existing results instead of becoming another analytics implementation.

### Zero-Cost Local Scope

The project is intentionally designed around:

```text
local machine
+
Docker
+
Kafka
+
Parquet
+
DuckDB
+
Streamlit
+
GitHub Actions
```

No paid service is required for the core project.

---

## Tradeoffs

### Local Kafka

The project uses a local single-broker Kafka environment.

This is appropriate for demonstrating partitioning, consumer groups, offset management, replay, and DLQ behavior without adding unnecessary infrastructure.

It is not intended to represent a highly available production Kafka deployment.

### Local File Storage

Bronze is stored on the local filesystem.

This makes Parquet behavior easy to inspect and keeps the project zero-cost.

A production system would normally use durable object storage or another shared storage layer.

### In-Process Metrics

Consumer counters are emitted locally through structured logs.

The project does not include an external metrics backend or monitoring stack.

### Manual Demo Failure Injection

Crash options exist to demonstrate specific reliability boundaries.

They are educational failure-injection controls rather than production application features.

---

## Intentional Non-Goals

The project intentionally does not include:

* Spark
* Airflow
* Kubernetes
* Kafka transactions
* exactly-once claims
* Schema Registry
* S3
* MinIO
* Iceberg
* Delta Lake
* dbt
* Prometheus
* Grafana
* cloud deployment
* authentication
* custom frontend

Adding those technologies would increase scope without being necessary to demonstrate the engineering concepts targeted by this project.

---

## What Would Change in Production

A production implementation would likely require additional capabilities depending on scale and business requirements.

Examples include:

* multi-broker Kafka with replication and operational monitoring
* durable shared object storage
* formal schema governance or a Schema Registry
* stronger deployment and configuration management
* centralized logs and metrics
* alerting
* retention policies
* access control and secrets management
* broader integration and end-to-end testing
* production orchestration where required
* disaster-recovery procedures
* explicit service-level objectives

Those are intentionally outside the scope of this zero-cost portfolio project.

---

## Why Event-Driven Instead of Batch

Batch and event-driven data platforms solve different engineering problems.

This project focuses on the challenges introduced by event-driven processing:

```text
Scheduled Batch Pipeline
vs
Event-Driven Streaming Pipeline
```

The event-driven architecture introduces concepts including:

```text
Kafka partitions
consumer groups
manual offset management
at-least-once delivery
DLQ handling
crash and replay behavior
stream-to-Parquet micro-batching
raw duplicate handling
downstream deduplication
event schema evolution
offline reconstruction from persisted events
dataset-level Data Quality
local operational analytics
```

The goal is not simply to process data faster.

The goal is to reason explicitly about event delivery, failure boundaries, replay, duplication, compatibility, and reconstruction.

---

## Documentation

### Setup

* [English Setup Guide](docs/SETUP_GUIDE_EN.md)
* [Hebrew Setup Guide](docs/SETUP_GUIDE_HE.md)

### Architecture and Engineering Decisions

* [Project Walkthrough](docs/PROJECT_WALKTHROUGH.md)
* [Architecture Diagram](docs/diagrams/architecture.png)
* [Event and Data Flow](docs/diagrams/event-data-flow.png)
* [Failure and Replay Flow](docs/diagrams/failure-replay-flow.png)
* [Offline Backfill Flow](docs/diagrams/offline-backfill-flow.png)

### Interview Demonstration

* [Demo Guide](docs/DEMO_GUIDE.md)

---

## Portfolio Demonstration

For a structured technical interview walkthrough, use:

[Demo Guide](docs/DEMO_GUIDE.md)

The final demo is designed to demonstrate:

```text
Kafka startup
→ multiple partitions
→ two consumers in one group
→ deterministic producer
→ valid streaming ingestion
→ poison event and DLQ
→ crash / replay
→ duplicate Bronze occurrence
→ Curated deduplication
→ mixed schema versions
→ DuckDB analytics
→ offline backfill
→ Data Quality
→ local dashboard
→ tests and CI
```

The purpose of the demo is not to show every command in the repository.

It is to make the main engineering decisions and their evidence understandable in a short technical walkthrough.
