DAILY REPORT

Last updated: 2026-08-27

Current Project Status

Project 4 — Real-Time Event-Driven Data Platform

Sprint 0 — COMPLETE AND VERIFIED

Sprint 1 — COMPLETE AND VERIFIED

Sprint 2 — COMPLETE AND VERIFIED

Sprint 3 — COMPLETE AND VERIFIED

Sprint 4 — COMPLETE AND VERIFIED

Sprint 5 — COMPLETE AND VERIFIED

Sprint 6 — COMPLETE AND VERIFIED

Sprint 7 — COMPLETE AND VERIFIED

Sprint 8 — COMPLETE AND VERIFIED

Sprint 9 — COMPLETE AND VERIFIED

Sprint 10 — IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED

Sprint 11 — COMPLETE AND VERIFIED

Sprint 12 — COMPLETE AND VERIFIED

Sprint 13 — NOT STARTED

Sprint 14 — NOT STARTED

Sprint 15 — NOT STARTED

Sprint 10 still has one intentionally deferred Definition of Done item: full schema-evolution / compatibility documentation. This will be completed in Sprint 15 together with the final project documentation.

Current next step:

Begin Sprint 13 — Data Quality.

Current System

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

Invalid events:

ValidationError
↓
orders.events.dlq.v1
↓
confirmed DLQ delivery
↓
source Kafka offset commit

Delivery model:

at-least-once ingestion
+
downstream deduplication

The project does not claim exactly-once delivery.

Important Existing Guarantees

Sprint 8 — Duplicate Delivery / Deduplication

Bronze intentionally allows duplicate event occurrences.

Duplicate sources include:

intentionally duplicated producer events

replay after crash between Parquet publish and Kafka commit

Curated deduplicates using event_id.

When multiple occurrences exist, the retained occurrence is selected deterministically by:

ingested_at
→ kafka_partition
→ kafka_offset

Duplicate metrics are available.

Sprint 9 — DuckDB Analytics

The project includes version-controlled analytical SQL:

sql/order_lifecycle.sql

sql/order_metrics.sql

sql/order_event_sequence.sql

sql/order_anomalies.sql

sql/demo_queries.sql

Supported analytical behavior includes:

order lifecycle reconstruction

lifecycle counters

business metrics

event sequencing

window functions

anomaly detection

event-date partition verification

order_id includes the generator seed:

order-{seed}-{order_number}

This prevents lifecycle collisions between datasets generated with different seeds.

Sprint 10 — Schema Evolution State

Sprint 10 added version-aware contracts.

Supported order_created contracts:

v1

customer_id

amount

currency

item_count

v2

Adds:

sales_channel

The change is additive.

Other event types remain v1 because their contracts did not change.

Validation now follows:

schema_version
↓
version contract
↓
event_type
↓
specific Pydantic model

Normalization produces a stable downstream schema:

v1 → sales_channel = NULL
v2 → sales_channel = supplied value

Historical Bronze files are not rewritten.

DuckDB reads old and new Parquet files using:

union_by_name = true

Unsupported future versions follow the existing validation failure / DLQ path.

A Sprint 10 CLI regression found during Sprint 11 was fixed:

--order-created-version is now correctly passed from producer.app to run_producer().

Full compatibility documentation remains intentionally deferred to Sprint 15.

Sprint 11 — Observability, Tests, CI, and Portability

Status:

COMPLETE AND VERIFIED

Sprint 11 objective:

Make the system diagnosable, verifiable, and reproducible from a clean clone.

Observability

Added:

src/consumer/observability.py

The consumer now uses lightweight structured JSON logging based on the Python standard library.

Logs contain useful context where relevant, including:

event

event_id

order_id

event_type

partition

offset

failure_category

error

timing information

Important failure categories include:

validation

parquet_sink

kafka_commit

kafka_consumer

dlq_publish

normalization_or_batch

failure_injection

No external observability stack was added.

No Prometheus, Grafana, distributed tracing, or additional infrastructure is required.

Consumer Metrics

Added lightweight in-process counters:

consumed_records

valid_records

invalid_records

dlq_records

batches_flushed

files_written

rows_written

processing_failures

Batch flush logging also records duration.

Important semantic distinction:

A validation failure successfully handled through the DLQ is not counted as a system processing failure.

Example:

consumed_records = 1
invalid_records = 1
dlq_records = 1
processing_failures = 0

A Parquet sink failure or Kafka commit failure is a processing failure.

Failure-Semantics Tests

Existing failure tests were strengthened to verify observability as well as behavior.

Parquet sink failure

Verified:

Parquet write fails
↓
Kafka offset is NOT committed
↓
batch remains pending
↓
processing_failures increments
↓
failure_category = parquet_sink

Crash after Parquet publish / before Kafka commit

Verified:

Parquet publish succeeds
↓
rows/files are written
↓
failure injected
↓
Kafka offset is NOT committed
↓
batch is not considered flushed

Expected metrics:

rows_written > 0
files_written > 0
batches_flushed = 0
processing_failures = 1

This preserves the project's at-least-once failure semantics.

Bad data / unsupported schema version

Verified:

invalid event
↓
validation failure
↓
DLQ delivery confirmed
↓
source Kafka offset committed

Expected metrics include:

invalid_records = 1
dlq_records = 1
processing_failures = 0

Observability Unit Tests

Added:

tests/test_consumer_observability.py

Tests verify:

metrics start at zero

counter snapshots are correct

structured logs are valid JSON

expected event context is present

failure logs contain failure_category

Python Portability

Import styles in tests were aligned with production imports.

Preferred imports now use src/ as the import root:

from contracts...
from producer...
from consumer...
from storage...

instead of loading the same source under both:

src.contracts...
contracts...

This avoids duplicate Python module/class identities.

pytest configuration now knows that packages live under src/.

Tests can run using:

python -m pytest -q

without manually setting:

PYTHONPATH=src

Editable Project Installation

pyproject.toml now supports installing the project itself using setuptools.

The development installation is:

python -m pip install -e ".[dev]"

After installation, runtime commands work without PYTHONPATH, including:

python -m producer.app --help
python -m consumer.app --help

Python Setup Script

Added:

scripts/setup_python.sh

The script:

verifies Python 3.14 availability

creates .venv when necessary

activates the virtual environment

installs project + dev dependencies

runs the test suite

This provides a reproducible Python bootstrap path for a new checkout.

Dependency Discovery During Clean-Clone Test

A real clean-environment test revealed that DuckDB requires pytz when returning timezone-aware timestamp values.

Although the project code does not directly import pytz, it is a runtime dependency of the tested DuckDB behavior.

pytz was therefore restored and pinned in pyproject.toml.

The clean-clone test then passed.

This was a useful portability finding that was hidden by the previously existing local environment.

Kafka Bootstrap

Added:

scripts/bootstrap_kafka.sh

The script:

starts the Kafka broker with Docker Compose

waits until Kafka is actually ready

creates orders.events.v1

ensures it has 3 partitions

creates orders.events.dlq.v1

ensures it has 1 partition

describes the topics for verification

Topic creation uses --if-not-exists, making the bootstrap safe to rerun.

This removes hidden local setup knowledge.

A new machine no longer needs the user to remember topic-creation commands manually.

Clean-Clone Verification

A separate clean copy of the repository was created and verified.

The clean environment contained no existing:

.venv

installed project package

local Python project state

generated Bronze data

From that environment:

scripts/setup_python.sh succeeded.

scripts/bootstrap_kafka.sh succeeded after the existing local broker released port 9092.

Runtime imports worked without PYTHONPATH.

The complete test suite passed.

Therefore the Sprint 11 portability requirement is verified:

The project can be recreated from a clean clone using repository-controlled setup.

CI

Added:

.github/workflows/tests.yml

GitHub Actions now runs automatically on:

push

pull request

The workflow:

checkout repository
↓
set up Python 3.14
↓
install project + dev dependencies
↓
python -m pytest -q

The workflow is currently green.

CI uses only GitHub-hosted infrastructure and requires no paid service, cloud account, Kafka cluster, or secret.

Repository Hygiene

Verified after Sprint 11:

git status --short

Clean.

git ls-files data

No tracked data files.

Secret search found only documentation / .gitignore references to the word "secret".

No actual:

password

API key

token

paid credential

was found.

data/ remains excluded from Git.

Sprint 11 Definition of Done

System can be recreated from a clean clone

VERIFIED.

Test suite proves meaningful behavior

VERIFIED.

The suite covers contracts, generator behavior, storage, deduplication, analytics, schema evolution, DLQ behavior, failure semantics, and observability.

Logs make failures understandable

VERIFIED.

Structured logs contain useful event/Kafka/failure context.

CI, if included, uses no paid infrastructure

VERIFIED.

GitHub Actions is enabled and green.

Repository hygiene

VERIFIED.

No generated data, credentials, or paid-service requirements are tracked.

Sprint 11 Result

Sprint 11 — COMPLETE AND VERIFIED

The major improvement is:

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

Sprint 12 — Replay and Backfill

Status:

COMPLETE AND VERIFIED

Sprint 12 objective:

Build a small offline replay / backfill path that rebuilds downstream analytical state from existing Bronze Parquet without regenerating source events and without requiring Kafka replay by default.

The implementation intentionally reuses the existing Curated deduplication and version-controlled DuckDB SQL rather than introducing a second transformation framework.

Offline Rebuild Module

Added:

src/backfill/rebuild.py

The module provides:

build_bronze_glob(...)

rebuild_downstream_views(...)

The rebuild flow is:

existing Bronze Parquet
↓
create_deduplicated_views(...)
↓
curated_order_events
↓
existing version-controlled SQL
↓
order_lifecycle
↓
order_metrics

curated_order_events
↓
order_event_sequence
↓
order_anomalies

No duplicate business logic was added.

The rebuild reuses:

existing Curated deduplication from src/curated/dedup.py

sql/order_lifecycle.sql

sql/order_metrics.sql

sql/order_event_sequence.sql

sql/order_anomalies.sql

Full Rebuild

A full rebuild reads all Bronze event-date partitions:

data/bronze/order_events/event_date=*/*.parquet

and recreates the downstream DuckDB views.

This means downstream state can be rebuilt from captured historical Bronze data without:

running the Producer

regenerating events

consuming from Kafka again

rewriting historical Bronze files

Bounded Backfill

The rebuild also supports an optional bounded backfill by event_date.

Example logical scope:

event_date=2026-01-01
↓
read only that Bronze partition
↓
rebuild downstream state for that bounded input

The test dataset clarified an important semantic distinction:

event_date is derived from the event's occurred_at, not from ingested_at.

Therefore:

occurred_at
→ business/event date partition

ingested_at
→ ingestion timing metadata

Deterministic Rebuild

Repeated rebuilds were verified to return the same logical downstream result.

The implementation does not append derived records on every run.

Instead it recreates DuckDB views using the existing SQL / Curated logic.

Verified behavior:

rebuild #1
→ downstream result A

rebuild #2
→ downstream result A

No accidental derived duplicates accumulate across rebuild runs.

This preserves the project's model:

Bronze may contain duplicate occurrences
↓
Curated deduplicates deterministically by event_id
↓
rebuilds remain logically stable

Bronze Immutability

Tests snapshot the Bronze Parquet files before and after rebuild.

Verified:

Bronze before rebuild
=
Bronze after rebuild

The Sprint 12 path only reads Bronze.

It does not call the Parquet sink and does not publish additional Bronze files.

Therefore historical Bronze remains immutable during downstream replay / backfill.

Offline Backfill CLI

Added:

src/backfill/app.py

The command:

python -m backfill.app

performs a full offline rebuild from existing Bronze.

Optional bounded mode:

python -m backfill.app --event-date 2026-01-01

The CLI prints a small deterministic JSON report including downstream information such as:

rebuild mode

selected event date when bounded

curated event count

total orders

paid orders

cancelled orders

shipped orders

payment completion rate

cancellation rate

average lifecycle timings

anomaly count

The CLI does not introduce new analytical formulas.

It only reports results produced by the existing downstream views.

Kafka Independence

The offline integration was run successfully without Kafka being part of the rebuild path.

The intended execution is:

existing Bronze
↓
DuckDB / Curated / SQL
↓
rebuild result

not:

Kafka
↓
Consumer
↓
new Bronze occurrences

Kafka replay remains a separate recovery mechanism and is not the default mechanism for Sprint 12 downstream rebuilds.

During CLI verification, an initial ModuleNotFoundError was traced to the shell still using the .venv from the earlier Sprint 11 clean-clone verification directory.

After activating the repository's correct virtual environment, the offline backfill command ran successfully.

This was an environment-selection issue, not a code defect.

Sprint 12 Tests

Added:

tests/test_backfill_rebuild.py

The tests verify:

rebuild from Bronze

deterministic repeated rebuild

no accumulation of derived duplicates

Bronze files remain unchanged

known-answer lifecycle / metrics behavior remains correct

bounded backfill reads only the requested event_date partition

data from a different event-date partition is excluded from the bounded rebuild

The bounded test uses different generator seeds and shifts the second dataset's occurred_at values by one day so the two datasets are physically written to different Bronze event-date partitions.

Regression Verification

After Sprint 12 implementation, the complete project test suite was run using:

python -m pytest -q

and passed.

No regressions were observed in the completed Sprint 0–11 behavior.

Sprint 12 Definition of Done

Explain Kafka replay vs offline replay vs backfill vs reprocessing

VERIFIED.

Mental model:

reprocessing
= process existing data again

Kafka replay
= reread historical records from Kafka

offline replay
= rebuild downstream state directly from already captured durable data

backfill
= reprocess a bounded historical scope

Rebuild downstream state from Bronze without regenerating source events

VERIFIED.

Repeated rebuild is deterministic and does not accumulate accidental derived duplicates

VERIFIED.

Existing transformation logic is reused instead of duplicated

VERIFIED.

Offline backfill does not require Kafka broker

VERIFIED.

Bronze remains immutable

VERIFIED.

Known-answer lifecycle / analytics results still match the source data

VERIFIED.

Bounded backfill affects only the requested scope

VERIFIED.

Sprint 12 Result

Sprint 12 — COMPLETE AND VERIFIED

The major architectural improvement is:

Before Sprint 12:
Bronze fed Curated / analytics during normal use

After Sprint 12:
Bronze is also a durable downstream rebuild source
+
full offline rebuild is supported
+
bounded event-date backfill is supported
+
repeated rebuild is deterministic
+
Bronze remains immutable
+
Kafka is not required for downstream reprocessing

Important mental model:

Bronze = captured historical facts

Curated / lifecycle / metrics / anomalies
= derived analytical state that can be rebuilt

Updated Roadmap

Sprint 12 — Replay and Backfill

COMPLETE AND VERIFIED.

Implemented:

offline rebuild from existing Bronze

full rebuild

bounded event_date backfill

deterministic repeated rebuild

Bronze immutability verification

reuse of existing Curated / SQL logic

offline CLI with no Kafka dependency

automated backfill tests

full-suite regression verification

Sprint 13 — Data Quality

NOT STARTED.

Will add dataset-level quality checks beyond Pydantic validation.

Sprint 14 — Local Analytics Dashboard

NOT STARTED.

Will expose existing DuckDB analytics through a lightweight local UI without duplicating business logic.

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

NOT STARTED.

Final documentation sprint.

Will include:

README

architecture

setup

failure semantics

schema evolution / compatibility

replay/backfill

data quality

dashboard usage

reproducible demo

portfolio presentation

interview preparation

Sprint 10 may be relabeled fully COMPLETE AND VERIFIED after its deferred compatibility documentation is completed here.

Next Conversation

Before starting Sprint 13:

Inspect the actual latest repository / ZIP.

Read PROJECT_MASTER_GUIDE.md completely.

Read LEARNING_PROFILE.md.

Read PROJECT_STATE.md.

Read this DAILY_REPORT.md.

Confirm Sprint 0–9 COMPLETE AND VERIFIED.

Confirm Sprint 10 IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED with documentation deferred to Sprint 15.

Confirm Sprint 11 COMPLETE AND VERIFIED.

Confirm Sprint 12 COMPLETE AND VERIFIED.

Read the exact Sprint 13 scope and Definition of Done from the Master Guide before proposing implementation.

Inspect the existing contracts, Bronze, Curated, lifecycle, metrics, anomalies, replay/backfill code, and relevant tests before deciding where dataset-level data-quality checks belong.

Do not repeat verification for completed sprints unless repository inspection reveals a real regression.

Do not jump ahead to Sprint 14–15 while implementing Sprint 13.