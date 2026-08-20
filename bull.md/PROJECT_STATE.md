PROJECT STATE

Last updated: 2026-08-21

Current Status

Project 4 — Real-Time Event-Driven Data Platform

Sprint 0 — Scope Freeze, Decisions, and Bootstrap: COMPLETE and VERIFIED.

Next sprint: Sprint 1 — Kafka Fundamentals and Local Broker.

Do not proceed beyond Sprint 1 until its Definition of Done is verified.

What Sprint 0 Completed

Confirmed the project architecture and zero-cost constraint.

Explained and accepted the roles of the core components:

Kafka: durable event log / event transport, offsets, replay, partitions, consumer groups, failure semantics.

Pydantic: event contract definition and validation.

Parquet: analytical columnar file storage.

DuckDB: local SQL analytics directly over Parquet.

Docker: local Kafka runtime without installing/managing Kafka directly on macOS.

Explicitly rejected Spark and Airflow for now because they do not solve a current project problem.

Created and activated a local Python virtual environment: .venv.

Created pyproject.toml and pinned the initial Python dependencies.

Installed the project dependencies successfully.

Verified dependency compatibility and imports.

Verified Docker Engine is running.

Verified Python compilation with compileall.

Verified Local Environment

macOS: 26.5.2

Architecture: arm64

Python: 3.14.6

pip: 26.1.2

Docker: 29.6.2

Docker Compose: 5.3.1

Git: 2.50.1 (Apple Git-155)

Pinned Python Dependencies

From pyproject.toml:

confluent-kafka==2.15.0

pydantic==2.13.4

pyarrow==25.0.0

duckdb==1.5.5

dev: pytest==9.1.1

Python requirement: >=3.14,<3.15

Verification Evidence

The following checks passed:

python -m pip check
→ No broken requirements found.

import confluent_kafka, pydantic, pyarrow, duckdb, pytest
→ all imports OK

python -m pytest --version
→ pytest 9.1.1

docker info --format '{{.ServerVersion}}'
→ 29.6.2

Loaded package versions:
confluent-kafka 2.15.0
pydantic 2.13.4
pyarrow 25.0.0
duckdb 1.5.5

python -m compileall -q -x '(^|/)\.venv/' .
→ no output / success

Frozen Initial Kafka Names

Main topic: orders.events.v1

DLQ topic: orders.events.dlq.v1

Consumer group: orders-storage-consumer

These names are decisions for the current design, not permanent laws. Revisit only if new evidence creates a real reason.

Repository Notes

README.md is intentionally deferred to Sprint 12 / portfolio finish.

Separate ADR / docs/decisions files are intentionally not required. Important technology decisions still need to be understood and explainable in conversation and code review.

An automatically generated src/real_time_event_driven_data_platform.egg-info/ directory appeared after editable/local project installation; it was removed.

*.egg-info/ was added to .gitignore.

At the end of Sprint 0, the intended meaningful uncommitted project file was pyproject.toml (plus any documentation/state files subsequently updated).

Sprint 1 Objective

Learn Kafka as a system before building meaningful application logic. Sprint 1 should cover the concepts of:

broker

record

topic

partition

key

offset

retention

replay

consumer groups at the appropriate introductory level

KRaft at a high level only

Then build only the minimum needed to observe those concepts:

one local Kafka broker in Docker Compose

a test topic

small Kafka CLI experiments

tiny Python producer/consumer experiments where the guide calls for them

Intentionally Not Building Yet

Do not begin these until their planned sprints:

real project producer implementation

Pydantic event contracts

reliable consumer / manual offset processing

DLQ implementation

Parquet storage pipeline

DuckDB analytical layer

schema evolution

observability / CI

portfolio README

First Step for the Next Conversation

Read PROJECT_MASTER_GUIDE.md.

Read LEARNING_PROFILE.md.

Read this PROJECT_STATE.md.

Inspect the actual repository.

Confirm Sprint 0 evidence still exists.

Start Sprint 1 by teaching Kafka broker/topic/record fundamentals before creating the broker configuration.