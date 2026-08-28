PROJECT STATE

Last updated: 2026-08-28

Project

Project 4 — Real-Time Event-Driven Data Platform

Current phase:

Sprint 13 COMPLETE AND VERIFIED

Next:

Sprint 14 — Local Analytics Dashboard

Sprint Status

Sprint

Status

Sprint 0 — Environment and Project Foundation

COMPLETE AND VERIFIED

Sprint 1 — Kafka Fundamentals and Local Broker

COMPLETE AND VERIFIED

Sprint 2 — Versioned Event Contracts

COMPLETE AND VERIFIED

Sprint 3 — Deterministic Producer

COMPLETE AND VERIFIED

Sprint 4 — Partitions, Keys, and Consumer Groups

COMPLETE AND VERIFIED

Sprint 5 — Manual Offsets and At-Least-Once Semantics

COMPLETE AND VERIFIED

Sprint 6 — Validation and DLQ

COMPLETE AND VERIFIED

Sprint 7 — Micro-Batching and Parquet Bronze

COMPLETE AND VERIFIED

Sprint 8 — Duplicate Delivery and Deduplication

COMPLETE AND VERIFIED

Sprint 9 — DuckDB Analytics

COMPLETE AND VERIFIED

Sprint 10 — Schema Evolution

IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED

Sprint 11 — Observability, Tests, CI, and Portability

COMPLETE AND VERIFIED

Sprint 12 — Replay and Backfill

COMPLETE AND VERIFIED

Sprint 13 — Data Quality

COMPLETE AND VERIFIED

Sprint 14 — Local Analytics Dashboard

NOT STARTED

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

NOT STARTED

Important Sprint 10 Status Note

Sprint 10 implementation and technical behavior are verified.

One Definition of Done item remains intentionally deferred:

full schema-evolution / compatibility documentation

This will be completed as part of Sprint 15 together with the final project documentation.

Do not reopen Sprint 10 implementation unless a real regression is discovered.

Current Architecture

Primary ingestion path:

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

Downstream analytical path:

existing Bronze Parquet
↓
DuckDB
↓
Curated deduplicated view
↓
Order lifecycle reconstruction
↓
Metrics / sequences / anomalies / analytics

Sprint 12 also adds an offline rebuild path over the same Bronze and the same downstream transformation logic:

existing Bronze Parquet
↓
offline replay / backfill
↓
existing Curated dedup logic
↓
existing version-controlled SQL
↓
rebuilt analytical state / deterministic report

Kafka is not required for the offline rebuild path itself.

Sprint 13 adds a dataset-level Data Quality path on top of the same rebuilt analytical state:

existing Bronze Parquet
↓
rebuild_downstream_views()
↓
Bronze / Curated / lifecycle / anomalies views
↓
Data Quality runner
↓
structured PASS / WARN / FAIL report

The Data Quality path is also offline and does not require Producer, Kafka, Consumer, or source-event regeneration.

Invalid data:

ValidationError
↓
orders.events.dlq.v1
↓
confirmed DLQ delivery
↓
source Kafka offset commit

Delivery Semantics

The project implements:

at-least-once ingestion
+
downstream deduplication

The project does not claim exactly-once delivery.

Source Kafka offsets are committed only after the relevant durable outcome succeeds.

For valid events:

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

For invalid events:

Kafka record
↓
validation fails
↓
DLQ publish confirmed
↓
source Kafka offset commit

A crash after Parquet publish but before Kafka commit can cause the same source event to be processed again.

This duplicate occurrence is expected under at-least-once semantics.

Bronze therefore allows duplicates.

Curated removes them deterministically.

Kafka State

Main topic:

orders.events.v1

Partitions:

3

DLQ topic:

orders.events.dlq.v1

Partitions:

1

Record key:

order_id

This preserves partition affinity for events belonging to the same order.

Event Contracts

Contracts are implemented with strict Pydantic models.

Core event types:

order_created

payment_completed

order_cancelled

order_shipped

Unexpected fields are rejected.

Invalid field types and invalid values are rejected predictably.

The common event envelope includes:

event_id

event_type

schema_version

occurred_at

order_id

Schema Evolution

Validation is version-aware.

Conceptually:

schema_version
↓
version contract
↓
event_type
↓
specific Pydantic model

order_created v1

Payload includes:

customer_id

amount

currency

item_count

order_created v2

Adds:

sales_channel

This is an additive schema change.

Other event types remain v1 because their contracts have not changed.

Stable Downstream Schema

Normalization hides version branching from downstream analytics.

For order_created:

v1
→ sales_channel = NULL

v2
→ sales_channel = supplied value

PARQUET_SCHEMA contains sales_channel.

Historical Bronze files are not rewritten.

DuckDB reads historical and new files together using:

union_by_name = true

Therefore missing columns in historical files become NULL.

Unsupported future schema versions fail validation and follow the DLQ path.

Producer

Important files:

src/producer/app.py
src/producer/generator.py

The producer supports deterministic generation using a seed.

Important properties:

deterministic event generation

coherent order lifecycles

deterministic event IDs

deterministic order IDs

Kafka key = order_id

delivery acknowledgement handling

configurable generation rate

intentional duplicate generation

configurable order_created v1/v2 generation

Order IDs include the seed:

order-{seed}-{order_number}

This prevents order lifecycle collisions between independently generated datasets.

Producer CLI supports:

--event-count
--seed
--generation-rate
--duplicate-first-event
--order-created-version {1,2}

A Sprint 10 CLI regression discovered during Sprint 11 was fixed so --order-created-version is correctly passed into producer execution.

Consumer

Important files:

src/consumer/app.py
src/consumer/batch.py
src/consumer/observability.py

The consumer currently handles:

Kafka subscription

consumer-group rebalancing

manual offset commits

version-aware validation

DLQ routing

normalization

micro-batching

Parquet publishing

failure injection

structured logging

lightweight metrics

Automatic Kafka offset commits are disabled.

DLQ

Topic:

orders.events.dlq.v1

A DLQ record contains:

original payload

validation error

source topic

source partition

source offset

failure timestamp

Important guarantee:

DLQ publish must be confirmed
before
source Kafka offset commit

If DLQ delivery fails, the source record is not committed.

Micro-Batching

Default limits:

MAX_BATCH_RECORDS = 100
MAX_BATCH_WAIT_SECONDS = 5.0

A batch tracks:

normalized rows

Kafka topic

partition

offset

next commit positions

Offsets are committed only after successful Parquet publishing.

Bronze Storage

Storage format:

Parquet

Storage layer:

PyArrow

Path:

data/bronze/order_events/

Partitioning includes:

event_date

Bronze is intentionally treated as an immutable raw analytical history.

Bronze duplicates are allowed.

Future replay/backfill work must not mutate or rewrite historical Bronze by default.

Duplicate Semantics

Duplicate sources include:

Producer duplicate

Same logical event intentionally published more than once.

Replay duplicate

Possible when:

Parquet publish succeeds
↓
process crashes
↓
Kafka commit never happens
↓
same source record is processed again

Deduplication key:

event_id

When multiple occurrences exist, Curated retains the deterministic first occurrence according to:

ingested_at
→ kafka_partition
→ kafka_offset

Duplicate metrics expose:

raw count

unique event count

duplicate count

DuckDB / Curated Layer

Important implementation:

src/curated/dedup.py

Curated is built from Bronze Parquet.

DuckDB reads Parquet directly.

The Curated layer provides a stable deduplicated analytical view without rewriting Bronze.

Analytics

Version-controlled SQL:

sql/order_lifecycle.sql
sql/order_metrics.sql
sql/order_event_sequence.sql
sql/order_anomalies.sql
sql/demo_queries.sql

Implemented analytical capabilities include:

order lifecycle reconstruction

event counts

lifecycle counts

business metrics

event sequencing

window functions

anomaly detection

duplicate metrics

event-date partition verification

Analytics operate on the deduplicated downstream representation rather than raw duplicate Bronze occurrences when appropriate.

Replay and Backfill

Sprint 12 added a small offline rebuild/backfill path that starts from existing Bronze Parquet.

Important implementation:

src/backfill/rebuild.py
src/backfill/app.py

The rebuild path deliberately reuses the existing Curated and SQL transformation logic.

It does not create a second transformation framework and does not duplicate analytics business logic in Python.

Conceptually:

existing Bronze
↓
create_deduplicated_views()
↓
curated_order_events
↓
existing order_lifecycle.sql
↓
existing order_metrics.sql
↓
existing order_event_sequence.sql
↓
existing order_anomalies.sql

Full Rebuild

Default Bronze scope:

data/bronze/order_events/event_date=/.parquet

This rebuilds downstream analytical state from all currently available Bronze partitions.

Normal command:

python -m backfill.app

The command does not require Producer, Consumer, or Kafka to be running.

Bounded Backfill

The same implementation supports an optional natural partition boundary using event_date.

Example:

python -m backfill.app --event-date 2026-01-01

This scopes Bronze reads to:

data/bronze/order_events/event_date=2026-01-01/*.parquet

event_date is derived from the event's occurred_at, not from ingested_at.

This distinction was verified while testing bounded backfill.

Rebuild Semantics

Bronze is treated as immutable input.

The rebuild path reads Bronze but does not publish or rewrite Bronze Parquet.

Derived state is rebuilt through DuckDB views using existing CREATE OR REPLACE VIEW logic.

Therefore repeated rebuilds do not append accidental derived duplicates.

Mental model:

Bronze = durable captured history

Curated / lifecycle / metrics / anomalies = reproducible downstream state

Replay Terminology

In this project:

Kafka replay — re-read source records from Kafka offsets and pass them through ingestion again.

offline replay — reprocess already-captured Bronze without using Kafka.

reprocessing — the broader act of processing existing data again.

backfill — reprocess a historical subset or missing range, such as one event_date.

Kafka replay is not the default Sprint 12 mechanism because the required source history is already durably represented in Bronze.

Sprint 12 Verification

Added:

tests/test_backfill_rebuild.py

Verified behavior includes:

full downstream rebuild from Bronze

deterministic repeated execution

no accumulation of derived duplicates

Bronze files unchanged before vs after rebuild

known-answer lifecycle / analytics results

bounded rebuild by event_date

bounded scope excludes events from other event-date partitions

offline command works without Kafka being used

Known-answer test dataset:

seed = 17
events = 10
total_orders = 4
paid_orders = 2
cancelled_orders = 2
shipped_orders = 2
payment_completion_rate = 0.5
cancellation_rate = 0.5
avg_creation_to_payment_seconds = 1.0
avg_creation_to_shipment_seconds = 2.0
anomaly_count = 0

A test-construction issue was found and corrected during bounded-backfill verification: changing only ingested_at does not create a different event_date partition because Bronze partitioning follows occurred_at. The second fixture day was therefore created by shifting occurred_at by one day.

The full regression suite was run after Sprint 12 changes and is green.

Data Quality

Sprint 13 adds explicit dataset-level and cross-event quality guarantees beyond per-event Pydantic validation.

Important implementation:

src/quality/runner.py
src/quality/app.py

Core distinction:

Pydantic validation
= one event is structurally / contractually valid

Data Quality
= the stored dataset and relationships between events still satisfy the guarantees of the relevant layer

Quality Result Model

The runner returns structured QualityCheckResult values containing:

check_name

status

observed

expected

details

Supported statuses:

PASS

WARN

FAIL

Status semantics:

PASS
= the guarantee is satisfied

WARN
= an observable condition exists but is allowed by the architecture

FAIL
= a hard guarantee of the relevant layer is violated

Layer-Specific Duplicate Semantics

Bronze duplicates are allowed under at-least-once ingestion.

Therefore:

Bronze duplicate count = 0
→ PASS

Bronze duplicate count > 0
→ WARN

No arbitrary duplicate threshold is used.

Curated guarantees one logical row per event_id.

Therefore any duplicate event_id remaining in Curated produces FAIL.

This distinction is explicitly tested.

Bronze Dataset Checks

The runner currently checks:

required identity and Kafka metadata fields are not NULL

persisted event_type / schema_version combinations are supported

event_date equals the date portion of occurred_at

stored order_created amount remains positive

stored order_created item_count remains positive

Required stored fields include:

event_id

order_id

event_type

schema_version

occurred_at

kafka_topic

kafka_partition

kafka_offset

ingested_at

event_date

Supported persisted schema-version combinations currently are:

order_created v1

order_created v2

payment_completed v1

order_cancelled v1

order_shipped v1

Curated Check

The Curated quality guarantee currently checked is:

event_id uniqueness

Any duplicate event_id remaining after Curated deduplication is a hard failure.

Lifecycle / Cross-Event Quality

Sprint 13 deliberately reuses existing analytical logic rather than duplicating lifecycle rules in Python.

The quality runner consumes the existing order_anomalies view produced from:

sql/order_event_sequence.sql
sql/order_anomalies.sql

Current lifecycle quality checks are:

every order begins with order_created

every shipment has a prior payment_completed event

no shipment occurs after cancellation

These correspond to the existing anomaly types:

first_event_is_not_order_created

shipment_without_prior_payment

shipment_after_cancellation

This proves an important project concept:

multiple events can each pass Pydantic validation individually
while
the combined lifecycle can still be logically invalid

Quality CLI / Report

Command:

python -m quality.app

Execution path:

existing Bronze Parquet
↓
rebuild_downstream_views(...)
↓
existing Bronze / Curated / lifecycle / anomaly views
↓
run_quality_checks(...)
↓
structured JSON report

The report includes:

overall_status

summary.total_checks

summary.passed

summary.warnings

summary.failed

full structured details for every check

Overall report semantics:

FAIL
when at least one hard quality guarantee fails

WARN
when there are warnings but no failures

PASS
when there are no warnings or failures

Sprint 13 Real Dataset Verification

The quality CLI was run against the repository's existing Bronze data.

Observed result:

total_checks = 9

passed = 8

warnings = 1

failed = 0

overall_status = WARN

The single warning was:

bronze_duplicate_events

Observed duplicate occurrence count:

1

This is expected under the project's at-least-once ingestion model.

The important downstream result was:

Bronze duplicate occurrences = 1
→ WARN

Curated duplicate event_id values = 0
→ PASS

Therefore the real dataset confirms that Bronze preserves duplicate delivery history while Curated preserves logical event_id uniqueness.

All hard Data Quality guarantees passed on the real dataset.

Observability

Sprint 11 added:

src/consumer/observability.py

Observability is intentionally lightweight and uses the Python standard library.

No Prometheus, Grafana, distributed tracing system, or external monitoring infrastructure is used.

Structured Logs

Runtime logs use structured JSON.

Context is included where relevant:

event

event_id

order_id

event_type

partition

offset

failure_category

error

duration

Important failure categories include:

validation

parquet_sink

kafka_commit

kafka_consumer

dlq_publish

normalization_or_batch

failure_injection

Consumer Metrics

Current counters:

consumed_records

valid_records

invalid_records

dlq_records

batches_flushed

files_written

rows_written

processing_failures

Important interpretation:

A bad source event that is successfully handled through the DLQ is not a system processing failure.

Example:

consumed_records = 1
invalid_records = 1
dlq_records = 1
processing_failures = 0

A Parquet failure, Kafka commit failure, or similar infrastructure/processing failure increments processing_failures.

Batch flush duration is also logged.

Failure Injection / Failure Semantics

The consumer supports controlled failure modes used for testing and learning:

crash before processing

crash after processing

crash after commit

crash after Parquet publish and before Kafka commit

The most important current failure scenario is:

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

This behavior is intentional and verified.

Automated Tests

The test suite currently covers meaningful system behavior including:

event contracts

invalid contract behavior

deterministic generator behavior

producer behavior

consumer behavior

schema evolution

mixed v1/v2 processing

unsupported future versions

DLQ semantics

Parquet publishing

write failure behavior

crash-after-publish behavior

deduplication

DuckDB lifecycle reconstruction

analytics

observability counters

structured log content

failure-category logging

offline downstream rebuild from Bronze

deterministic repeated rebuild behavior

Bronze immutability during rebuild

bounded backfill by event_date

known-answer replay/backfill analytics

Data Quality clean-dataset behavior

Bronze duplicate WARN semantics

Curated duplicate FAIL semantics

required stored-field quality failures

unsupported persisted schema-version quality failures

event_date / occurred_at consistency failures

stored order_created business-value failures

lifecycle first-event quality failures

shipment-without-payment quality failures

shipment-after-cancellation quality failures

structured quality-report content and status aggregation

Current full suite is green after Sprint 13.

Normal test command:

python -m pytest -q

Manual PYTHONPATH=src is no longer required for pytest.

Import Identity / Packaging

Imports were aligned so src/ acts as the package root.

Preferred style:

from contracts...
from producer...
from consumer...
from storage...

Avoid mixing this with:

from src.contracts...

Loading the same source through different module names can create duplicate Python class identities and break checks such as isinstance().

This issue was discovered during Sprint 10 and addressed as part of Sprint 11 portability work.

Python Environment / Packaging

Python requirement:

=3.14,<3.15

Core dependencies are declared and pinned in:

pyproject.toml

The project supports editable installation:

python -m pip install -e ".[dev]"

After installation, modules can run directly:

python -m producer.app
python -m consumer.app

without manually setting PYTHONPATH.

Setup Automation

Python

Script:

scripts/setup_python.sh

Responsibilities:

verify Python 3.14

create .venv when needed

activate the virtual environment

install project + development dependencies

run the test suite

Kafka

Script:

scripts/bootstrap_kafka.sh

Responsibilities:

start Kafka

wait until the broker is ready

create the main event topic if missing

create the DLQ topic if missing

verify topic configuration

Topic creation is idempotent through --if-not-exists.

Clean-Clone Verification

Sprint 11 included a real clean-environment verification.

A clean project copy was created without relying on the existing .venv or previous local project state.

Verified:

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

Kafka bootstrap was also verified from the clean project after port 9092 was made available.

Producer and Consumer imports worked without PYTHONPATH.

This satisfies the Sprint 11 portability requirement.

Dependency Note

During clean-clone testing, DuckDB timestamp behavior exposed a hidden runtime dependency on:

pytz

The dependency was restored and pinned in pyproject.toml.

This issue was not visible in the older local environment because pytz was already installed there.

The clean-clone verification passed after the dependency was restored.

CI

Workflow:

.github/workflows/tests.yml

GitHub Actions runs on:

push

pull request

Pipeline:

checkout
↓
Python 3.14
↓
install project + dev dependencies
↓
pytest

The workflow is currently green.

CI requires:

no Kafka service

no cloud account

no paid infrastructure

no secret credentials

Repository Hygiene

Verified after Sprint 11:

Git working tree clean

data/ not tracked

generated data excluded from Git

no real passwords

no API keys

no authentication tokens

no paid credentials

no paid service required for the core project

Current Zero-Cost Constraints

Continue to avoid adding these unless a future Master Guide sprint explicitly requires them or a real technical need appears:

Schema Registry

Kafka transactions

exactly-once claims

S3

MinIO

Iceberg

Delta Lake

Spark

dbt

Airflow

Kubernetes

cloud services

Prometheus / Grafana

heavy benchmarking infrastructure

The project remains intentionally local and zero-cost.

Current Important Files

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

backfill/
    rebuild.py
    app.py

quality/
    runner.py
    app.py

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
test_backfill_rebuild.py
test_quality_runner.py
test_quality_report.py

.github/
workflows/
tests.yml

docker-compose.yml
pyproject.toml

Sprint 11 Final State

Sprint 11 Definition of Done:

System can be recreated from a clean clone

VERIFIED

Test suite proves meaningful behavior

VERIFIED

Logs make failures understandable

VERIFIED

CI, if included, uses no paid infrastructure

VERIFIED

Repository hygiene

VERIFIED

Final status:

Sprint 11 — COMPLETE AND VERIFIED

Sprint 12 Final State

Sprint 12 objective:

Demonstrate that downstream analytical state can be rebuilt from already-captured Bronze Parquet without regenerating source events and without requiring Kafka replay by default.

Implemented:

offline rebuild from existing Bronze

full downstream rebuild

bounded rebuild by event_date

reuse of existing Curated dedup logic

reuse of existing version-controlled SQL

deterministic JSON result/report through the CLI

no new storage layer

no Kafka dependency for the offline path

Sprint 12 Definition of Done:

Student can explain Kafka replay vs offline replay vs backfill vs reprocessing

VERIFIED

The project-specific distinction was taught and understood before implementation.

Downstream state can be rebuilt from Bronze without regenerating source events

VERIFIED

The offline path starts from existing Bronze Parquet.

Repeated execution is deterministic and does not accumulate accidental duplicates

VERIFIED

The same rebuild was executed twice in automated verification and produced the same logical Curated, lifecycle, metrics, and anomaly results.

Existing transformation logic is reused instead of forking business logic

VERIFIED

The backfill orchestrator calls the existing Curated builder and executes the existing SQL files.

No Kafka broker is required for the offline backfill path itself

VERIFIED

python -m backfill.app was run successfully without using Kafka.

Additional Sprint 12 invariants verified:

Bronze remains unchanged by rebuild

known-answer analytics remain correct

bounded backfill reads only the requested event_date scope

full regression test suite remains green

Final status:

Sprint 12 — COMPLETE AND VERIFIED

Sprint 13 Final State

Sprint 13 objective:

Add explicit dataset-level Data Quality beyond individual-event Pydantic validation, using the existing Python + DuckDB stack and the guarantees already defined by Bronze, Curated, and lifecycle analytics.

Implemented:

structured QualityCheckResult model

PASS / WARN / FAIL semantics

Bronze required-field checks

persisted schema-version compatibility checks

event_date / occurred_at consistency check

stored order_created positive-value check

Bronze duplicate measurement with WARN semantics

Curated event_id uniqueness with FAIL semantics

reuse of existing lifecycle anomaly SQL

cross-event lifecycle quality checks

structured JSON quality report

offline quality CLI over existing Bronze

clean and intentionally bad deterministic test scenarios

real Bronze dataset verification

full regression-suite verification

Sprint 13 Definition of Done:

Student can explain why a Pydantic-valid event can still belong to a bad dataset

VERIFIED

Quality checks exist at the correct dataset / layer level

VERIFIED

Bronze, Curated, and lifecycle guarantees are checked separately.

Clean deterministic data and deliberately bad data produce predictable results

VERIFIED

Failures identify which rule was violated and why

VERIFIED

Each result includes check_name, status, observed, expected, and details.

Bronze and Curated use different duplicate expectations

VERIFIED

Bronze duplicate occurrence
→ WARN

Curated duplicate event_id
→ FAIL

Implementation remains zero-cost and uses the existing stack

VERIFIED

No external Data Quality framework, cloud service, hosted quality platform, or paid infrastructure was added.

Focused verification:

python -m pytest -q tests/test_quality_runner.py tests/test_quality_report.py

Result:

5 passed

Real dataset verification:

python -m quality.app

Result:

9 checks
8 PASS
1 WARN
0 FAIL

overall_status = WARN

The warning is the expected Bronze duplicate occurrence under at-least-once ingestion.

Full regression verification:

python -m pytest -q

Result:

PASS

No regression was observed in completed Sprint 0–12 behavior.

Final status:

Sprint 13 — COMPLETE AND VERIFIED

Next Sprint

Sprint 14 — Local Analytics Dashboard

Status:

NOT STARTED

High-level direction from the Master Guide:

existing DuckDB views / version-controlled SQL
↓
lightweight local analytical serving layer
↓
main metrics / duplicates / anomalies / schema versions / Data Quality summary
↓
simple local dashboard

Sprint 14 objective:

Expose the existing analytical data product through a simple local interface so the project can be explored without manually writing or running SQL for every question.

Minimum useful capabilities from the Master Guide include:

headline order / lifecycle metrics

payment and cancellation rates

duplicate metrics

anomaly visibility

schema-version visibility

Data Quality summary from Sprint 13

date / event_date filtering where useful and already supported

Important boundaries:

The dashboard must consume existing DuckDB views / version-controlled SQL rather than recreate analytical formulas in UI code.

A lightweight local Python tool such as Streamlit is preferred only if compatibility is verified when Sprint 14 begins; another equally lightweight local option is acceptable.

No live WebSocket-style streaming is required.

Do not call the dashboard itself real-time unless that behavior is explicitly implemented and verified.

Do not add cloud deployment, authentication, or a production web backend.

The exact Sprint 14 scope and Definition of Done must be reread from PROJECT_MASTER_GUIDE.md before implementation.

Remaining Roadmap

Sprint 14 — Local Analytics Dashboard

Expose existing DuckDB / version-controlled SQL through a lightweight local dashboard without duplicating analytical business logic.

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

Final documentation and portfolio sprint.

Will close:

README

architecture documentation

complete setup instructions

failure semantics

schema evolution / compatibility documentation

replay/backfill documentation

data-quality documentation

dashboard usage

reproducible demo

portfolio presentation

interview preparation

Sprint 10 can become fully COMPLETE AND VERIFIED once its deferred compatibility documentation is completed during Sprint 15.

Rules for the Next Conversation

Before beginning Sprint 14:

Inspect the latest repository / ZIP in full.

Read PROJECT_MASTER_GUIDE.md in full.

Read bull.md/LEARNING_PROFILE.md in full.

Read bull.md/PROJECT_STATE.md in full.

Read bull.md/DAILY_REPORT.md in full.

Verify actual repository state before proposing code.

Confirm Sprint 0–9 COMPLETE AND VERIFIED.

Confirm Sprint 10 IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED with documentation intentionally deferred to Sprint 15.

Confirm Sprint 11 COMPLETE AND VERIFIED.

Confirm Sprint 12 COMPLETE AND VERIFIED.

Confirm Sprint 13 COMPLETE AND VERIFIED.

Read the exact Sprint 14 scope and Definition of Done from the Master Guide before implementation.

Inspect the existing DuckDB analytics, Curated views, lifecycle, metrics, anomalies, Data Quality runner/report, replay/backfill path, and relevant tests before choosing the dashboard serving approach.

Teach the analytical-serving / presentation-separation mental model before implementation.

Do not duplicate analytical formulas in dashboard UI code when existing SQL / DuckDB views already define them.

Do not repeat Sprint 0–13 verification unless an actual regression is found.

Do not jump ahead to Sprint 15 while implementing Sprint 14.