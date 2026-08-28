DAILY REPORT

Last updated: 2026-08-28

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

Sprint 13 — COMPLETE AND VERIFIED

Sprint 14 — COMPLETE AND VERIFIED

Sprint 15 — NOT STARTED

Sprint 10 still has one intentionally deferred Definition of Done item: full schema-evolution / compatibility documentation. This will be completed in Sprint 15 together with the final project documentation.

Current next step:

Begin Sprint 15 — Portfolio Finish, Demo, and Interview Preparation.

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
↓
Data Quality Runner
↓
PASS / WARN / FAIL structured report
↓
Dashboard data-loading layer
↓
Streamlit Local Analytics Dashboard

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

data/bronze/order_events/event_date=/.parquet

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

Sprint 13 — Data Quality

Status:

COMPLETE AND VERIFIED

Sprint 13 objective:

Add dataset-level data-quality checks beyond per-event Pydantic validation, using the existing Python + DuckDB stack and the existing analytical views.

The Sprint 13 implementation intentionally keeps data quality layer-aware.

Core mental model:

Pydantic validation
= is one event structurally and contractually valid?

Data Quality
= does the stored dataset, across rows, layers, and event sequences, still satisfy the system's guarantees?

A single event can be valid by itself while still participating in a bad lifecycle or inconsistent stored dataset.

Data Quality Module

Added:

src/quality/runner.py

src/quality/app.py

The runner defines a structured result model:

QualityCheckResult

Each result contains:

check_name

status

observed

expected

details

Supported statuses:

PASS

WARN

FAIL

The report therefore explains what was checked, what was observed, what rule was expected, and why the result passed, warned, or failed.

Layer-Specific Duplicate Semantics

Sprint 13 verifies explicitly that duplicate expectations differ by layer.

Bronze:

duplicate event occurrences are allowed under at-least-once ingestion

duplicates are measured

a duplicate count greater than zero produces WARN rather than FAIL

Curated:

event_id must be unique

any duplicate event_id remaining after Curated deduplication is a broken guarantee

such a result produces FAIL

Verified mental model:

Bronze duplicate
→ observable / expected under at-least-once
→ WARN

Curated duplicate
→ deduplication guarantee broken
→ FAIL

No arbitrary duplicate threshold was introduced.

Bronze Dataset Checks

The runner verifies required stored identity and Kafka metadata fields.

Required fields checked include:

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

Missing required values produce FAIL and the failure details identify which fields are missing.

Schema-Version Compatibility Check

Persisted event_type / schema_version combinations are checked against the contracts currently supported by the project.

Supported combinations:

order_created v1

order_created v2

payment_completed v1

order_cancelled v1

order_shipped v1

Example invalid stored combination:

payment_completed v2

Such a persisted combination produces FAIL.

Event-Date Consistency Check

The runner verifies:

event_date

CAST(occurred_at AS DATE)

This protects the event-date partitioning guarantee used by analytics and bounded backfill.

A mismatch produces FAIL.

Stored Business-Value Check

For stored order_created records, Sprint 13 verifies that:

amount > 0

item_count > 0

This verifies that core business invariants remain valid in the stored dataset after normalization / persistence.

Lifecycle / Cross-Event Quality

Sprint 13 does not duplicate lifecycle logic.

Instead, the Data Quality runner reuses the existing:

sql/order_event_sequence.sql

sql/order_anomalies.sql

The following lifecycle guarantees are exposed as explicit quality checks:

Every order begins with order_created

Every shipment has a prior payment_completed event

An order is not shipped after cancellation

The corresponding existing anomaly types are:

first_event_is_not_order_created

shipment_without_prior_payment

shipment_after_cancellation

If any of these anomalies are present, the related Data Quality check returns FAIL with an observed count and clear explanation.

This demonstrates the cross-event Data Quality concept:

Each individual event can be valid under Pydantic

while

the sequence of valid events for an order can still be logically invalid.

Quality Report / CLI

Added:

src/quality/app.py

The command:

python -m quality.app

runs Data Quality against the existing Bronze dataset.

Execution path:

existing Bronze Parquet
↓
rebuild_downstream_views(...)
↓
Bronze / Curated / lifecycle / anomalies views
↓
run_quality_checks(...)
↓
structured JSON report

The CLI does not require:

Producer

Kafka replay

Consumer

source-event regeneration

It reuses the existing offline downstream rebuild path from Sprint 12.

Overall Report Status

The structured report summarizes:

total_checks

passed

warnings

failed

and produces an overall status.

Overall status semantics:

FAIL
when at least one hard guarantee fails

WARN
when there are warnings but no failures

PASS
when there are neither warnings nor failures

Data Quality Tests

Added:

tests/test_quality_runner.py

tests/test_quality_report.py

The tests verify:

a deterministic clean dataset passes expected checks

Bronze duplicates produce WARN

Curated duplicates produce FAIL

Bronze and Curated therefore have different duplicate expectations

missing required stored fields produce a named FAIL

unsupported stored schema-version combinations produce a named FAIL

event_date / occurred_at mismatch produces a named FAIL

invalid stored order_created values produce a named FAIL

orders whose first event is not order_created produce FAIL

shipment without prior payment produces FAIL

shipment after cancellation produces FAIL

structured quality reports retain check name, status, observed value, expected rule, and useful details

Focused Verification

The Sprint 13 focused tests were run using:

python -m pytest -q tests/test_quality_runner.py tests/test_quality_report.py

Result:

5 passed

Real Dataset Verification

The Data Quality CLI was run against the repository's existing Bronze dataset using:

python -m quality.app

Observed result:

total_checks = 9

passed = 8

warnings = 1

failed = 0

overall_status = WARN

The single warning was:

bronze_duplicate_events

Observed duplicate occurrences:

1

This is expected and valid under the project's at-least-once ingestion model.

The important downstream verification was:

Bronze duplicate count = 1
→ WARN

Curated duplicate event_id count = 0
→ PASS

Therefore the existing Curated deduplication guarantee is working as intended on the real dataset.

All hard Data Quality guarantees passed on the real dataset.

Full Regression Verification

After Sprint 13 implementation, the complete project test suite was run using:

python -m pytest -q

and passed.

No regressions were observed in the completed Sprint 0–12 behavior.

Sprint 13 Definition of Done

Explain why a Pydantic-valid event can still belong to a bad dataset

VERIFIED.

Dataset / layer-level quality checks exist

VERIFIED.

Checks cover Bronze, Curated, and lifecycle behavior.

A clean deterministic dataset and intentionally bad datasets produce expected outcomes

VERIFIED.

Failures clearly identify which rule failed and why

VERIFIED.

Each result includes check_name, status, observed, expected, and details.

Bronze and Curated duplicate expectations differ explicitly

VERIFIED.

Bronze duplicate occurrence:

WARN

Curated duplicate event_id:

FAIL

Zero-cost requirement

VERIFIED.

The implementation uses only the existing Python + DuckDB + SQL stack.

No external Data Quality framework, cloud service, paid infrastructure, or monitoring platform was added.

Sprint 13 Result

Sprint 13 — COMPLETE AND VERIFIED

The major architectural improvement is:

Before Sprint 13:
individual events were validated
and downstream analytics could expose anomalies

After Sprint 13:
stored datasets have explicit layer-level guarantees
+
Bronze quality is measured without treating expected at-least-once duplicates as corruption
+
Curated uniqueness is enforced as a hard quality rule
+
stored schema / metadata / partition invariants are checked
+
cross-event lifecycle anomalies become explicit Data Quality failures
+
quality results are emitted as a structured, understandable report

Important mental model:

Pydantic validation
= one event is valid

Data Quality
= the dataset and its event relationships still satisfy the guarantees of the layer

Sprint 14 — Local Analytics Dashboard

Status:

COMPLETE AND VERIFIED

Sprint 14 objective:

Expose the existing analytical data product through a simple local interface so the project can be explored without manually writing or running SQL for every question.

The dashboard was intentionally implemented as a thin serving / presentation layer over the analytics that already existed.

Architectural mental model:

existing Bronze Parquet
↓
rebuild_downstream_views(...)
↓
existing Curated / lifecycle / metrics / anomaly SQL
+
existing Data Quality runner
↓
dashboard data-loading layer
↓
Streamlit presentation layer

The dashboard does not become a second analytics engine.

Core rule verified during implementation:

The UI may choose data scope and presentation.

The existing DuckDB views / version-controlled SQL remain the source of metric and anomaly definitions.

Streamlit Compatibility

Before implementation, current Streamlit compatibility with the project's Python 3.14 runtime was rechecked as required by the Master Guide.

Streamlit was confirmed suitable for the current environment.

Added runtime dependency:

streamlit==1.62.0

The dependency was added to the main project dependencies in:

pyproject.toml

It is a runtime dependency rather than a dev-only dependency because the dashboard is part of the runnable project.

The existing setup command:

python -m pip install -e ".[dev]"

therefore installs the dashboard dependency as part of a normal project setup.

Dashboard Package

Added:

src/dashboard/init.py

src/dashboard/data.py

src/dashboard/app.py

Data-Loading Layer

Added:

src/dashboard/data.py

This module acts as the boundary between the existing analytical system and the UI.

It does not redefine the analytical formulas.

It opens a local DuckDB connection, rebuilds the existing downstream views, runs the existing Data Quality checks, and converts query results into Python structures that Streamlit can display.

Main dashboard data includes:

order metrics

duplicate metrics

anomalies

schema-version visibility

Data Quality report

Important helper behavior:

_fetch_one_dict(...)

converts one DuckDB result row into a dictionary keyed by column name.

_fetch_all_dicts(...)

converts multiple DuckDB rows into a list of dictionaries.

These helpers are presentation-serving utilities only.

They do not contain business rules.

Existing Analytics Reuse

Order metrics are read from the existing:

order_metrics

view.

The dashboard therefore reuses existing definitions for:

total_orders

paid_orders

cancelled_orders

shipped_orders

payment_completion_rate

cancellation_rate

avg_creation_to_payment_seconds

avg_creation_to_shipment_seconds

The UI does not recalculate payment or cancellation rates.

Lifecycle anomalies are read from the existing:

order_anomalies

view.

The dashboard does not reimplement rules such as:

first_event_is_not_order_created

shipment_without_prior_payment

shipment_after_cancellation

Duplicate metrics reuse the existing Curated duplicate helper.

The dashboard exposes:

raw_count

unique_event_count

duplicate_count

without changing the established Bronze / Curated duplicate semantics.

Schema-Version Visibility

The dashboard adds a simple visibility query over the stored Bronze data grouped by:

event_type

schema_version

with an event count for each combination.

This is a serving / inspection query rather than a new business rule.

It allows the local UI to make schema evolution visible without changing the existing validation or normalization behavior.

Data Quality Integration

Sprint 14 reuses the existing Sprint 13 logic:

run_quality_checks(...)

build_quality_report(...)

The dashboard displays:

overall_status

total checks

passed checks

warnings

failed checks

and the detailed structured check results.

The UI therefore does not create a second Data Quality implementation.

Local Streamlit UI

Added:

src/dashboard/app.py

The dashboard provides a local browser interface containing:

Overview

Total Orders

Payment Rate

Cancellation Rate

Bronze Duplicates

Order Lifecycle

Paid Orders

Cancelled Orders

Shipped Orders

Unique Events

Average creation-to-payment time

Average creation-to-shipment time

Duplicate Metrics table

Schema Versions table

Anomalies visibility

Data Quality overall status and detailed checks

Formatting helpers such as percentage and seconds formatting are intentionally presentation-only.

For example:

0.5

is rendered as:

50.0%

but the UI does not calculate the 0.5 value itself.

Event-Date Filter

The dashboard includes a sidebar data-scope selector:

All dates

or

Specific date

When a specific date is selected, Streamlit passes the selected event_date into:

load_dashboard_data(...)

which passes it into the existing:

rebuild_downstream_views(...)

path.

The important architectural distinction is:

The UI changes the scope of the source data.

It does not change or duplicate the definition of the analytics.

Mental model:

selected event_date
↓
existing bounded rebuild path
↓
existing analytical SQL
↓
existing metrics / anomalies
↓
dashboard presentation

No UI-side metric formulas were introduced.

Dashboard Tests

Added:

tests/test_dashboard_data.py

The focused dashboard tests verify two different responsibilities.

Known-Answer Analytics Test

A deterministic generated dataset is written through the real normalization / Parquet path and loaded through the dashboard data layer.

The dashboard loader is verified against known analytical results, including:

4 total orders

2 paid orders

2 cancelled orders

2 shipped orders

50% payment completion rate

50% cancellation rate

expected lifecycle timing metrics

zero duplicates for the clean deterministic dataset

no lifecycle anomalies

PASS Data Quality result

This proves that the dashboard-serving layer consumes the existing analytics correctly.

Event-Date Scope Test

A deterministic two-day dataset is created.

Observed scope behavior is verified as:

All dates
→ 20 Bronze events

first event_date
→ 10 Bronze events

second event_date
→ 10 Bronze events

The schema-version row counts are also verified to follow the selected scope.

This proves that event_date filtering affects the underlying data scope rather than merely changing UI text.

Focused Verification

The focused dashboard test file was run using:

python -m pytest -q tests/test_dashboard_data.py

Both dashboard tests passed.

Manual UI Smoke Verification

The dashboard was launched locally using:

streamlit run src/dashboard/app.py

The browser UI loaded successfully.

The dashboard displayed the existing project analytics correctly.

The All dates scope worked.

The Specific date scope worked using event_date filtering.

The dashboard remained usable without any cloud service, paid dependency, secret, authentication system, or production backend.

A manual smoke check was intentionally used instead of browser automation because the Master Guide explicitly allows this and there was no real UI bug requiring heavier automation.

Full Regression Verification

After Sprint 14 implementation, the complete project test suite was run using:

python -m pytest -q

and passed.

No regression was observed in the completed Sprint 0–13 behavior.

Documented Local Launch Command

The local dashboard launch command is:

streamlit run src/dashboard/app.py

This command must remain part of the final project usage documentation in Sprint 15.

Sprint 14 Definition of Done

A user can inspect the main analytical results without writing SQL

VERIFIED.

The dashboard exposes existing order metrics, lifecycle metrics, duplicate metrics, schema versions, anomalies, and Data Quality results.

The UI does not duplicate core analytics / business logic

VERIFIED.

Existing DuckDB views, version-controlled SQL, duplicate helpers, rebuild logic, and Data Quality functions remain the source of truth.

The dashboard works locally from the documented setup

VERIFIED.

Streamlit is a normal runtime dependency, the existing editable project installation installs it, and the local launch command was successfully used.

The dashboard exposes meaningful existing results rather than decorative charts

VERIFIED.

The implementation prioritizes metrics, anomalies, schema versions, duplicates, Data Quality, and filtering.

No unnecessary frontend engineering or chart-heavy work was added.

The student can explain where the data comes from and which layer owns each calculation

VERIFIED.

Verified ownership model:

Bronze Parquet
= persisted source dataset

rebuild_downstream_views(...)
= selected downstream data scope and existing view reconstruction

Curated / SQL views
= deduplication, lifecycle, metric, sequencing, and anomaly logic

Data Quality runner
= dataset / layer guarantee evaluation

dashboard/data.py
= data-loading / serving boundary

dashboard/app.py
= presentation, local state, and filters

Scope Discipline

Sprint 14 did not add:

cloud deployment

user authentication

production web backend

BI platform

custom frontend framework

real-time push / WebSocket infrastructure

Prometheus / Grafana

paid services

No Sprint 15 work was intentionally pulled into Sprint 14 beyond recording the command that Sprint 15 must include in the final documentation.

Sprint 14 Result

Sprint 14 — COMPLETE AND VERIFIED

The major architectural improvement is:

Before Sprint 14:
The project already produced useful analytical and Data Quality results, but exploring them required knowing CLI commands, DuckDB views, or SQL.

After Sprint 14:
The same existing analytical data product is available through a lightweight local dashboard
+
metric definitions remain owned by existing SQL / DuckDB logic
+
Data Quality remains owned by the existing quality layer
+
schema evolution is visible
+
anomalies and duplicate behavior are inspectable
+
event_date can change the analytical data scope
+
the project is easier to demonstrate without turning it into a frontend project.

Important mental model:

The dashboard is a window into the data product.

It is not a second place to implement the data product.

Presentation chooses how results are shown.

Existing analytical layers remain responsible for what those results mean.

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

COMPLETE AND VERIFIED.

Implemented:

layer-aware Bronze / Curated / lifecycle quality checks

structured PASS / WARN / FAIL results

required-field checks

supported schema-version checks

event_date consistency checks

stored business-value checks

Bronze duplicate measurement with WARN semantics

Curated event_id uniqueness with FAIL semantics

reuse of existing lifecycle anomaly SQL

structured JSON report

offline Data Quality CLI

clean and intentionally bad deterministic test datasets

real Bronze verification

full-suite regression verification

Sprint 14 — Local Analytics Dashboard

COMPLETE AND VERIFIED.

Implemented:

Streamlit local dashboard

thin dashboard data-loading layer

reuse of existing DuckDB / version-controlled SQL analytics

headline order / lifecycle metrics

payment and cancellation rates

duplicate metrics

anomaly visibility

schema-version visibility

Sprint 13 Data Quality summary and detailed checks

All dates / Specific date event_date filtering

deterministic known-answer dashboard tests

event-date scope test

manual local UI smoke verification

documented local launch command

full-suite regression verification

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

Before starting Sprint 15:

Inspect the actual latest repository / ZIP.

Read PROJECT_MASTER_GUIDE.md completely.

Read LEARNING_PROFILE.md.

Read PROJECT_STATE.md.

Read this DAILY_REPORT.md.

Confirm Sprint 0–9 COMPLETE AND VERIFIED.

Confirm Sprint 10 IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED with its intentionally deferred compatibility documentation now due in Sprint 15.

Confirm Sprint 11 COMPLETE AND VERIFIED.

Confirm Sprint 12 COMPLETE AND VERIFIED.

Confirm Sprint 13 COMPLETE AND VERIFIED.

Confirm Sprint 14 COMPLETE AND VERIFIED.

Read the exact Sprint 15 scope and Definition of Done from PROJECT_MASTER_GUIDE.md before proposing any work.

Inspect the complete current architecture, setup scripts, SQL analytics, schema evolution behavior, replay/backfill path, Data Quality layer, dashboard package, tests, CI, and existing documentation before deciding what final documentation or demo work is still missing.

Sprint 15 is the final portfolio / demo / interview-preparation sprint.

Complete the full schema-evolution / compatibility documentation intentionally deferred from Sprint 10.

Document dashboard usage, including:

streamlit run src/dashboard/app.py

Do not change established business semantics merely for presentation.

Do not introduce cloud infrastructure, paid services, large frameworks, or new architectural scope unless repository inspection reveals a genuine blocking red flag.

Prefer final documentation, reproducible demo flow, architecture explanation, setup clarity, portfolio presentation, and interview readiness over new platform features.

Do not reopen completed Sprint 0–14 implementation unless a real regression or contradiction is found during repository inspection.