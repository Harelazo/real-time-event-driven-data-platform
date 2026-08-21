PROJECT STATE

Last updated: 2026-08-21

Current Status

Project 4 — Real-Time Event-Driven Data Platform

Sprint 0 — Scope Freeze, Decisions, and Bootstrap: COMPLETE and VERIFIED.

Sprint 1 — Kafka Fundamentals and Local Broker: COMPLETE and VERIFIED.

Next sprint: Sprint 2 — Versioned Event Contracts.

Sprint 2 has NOT started yet.

Do not proceed beyond Sprint 2 until its Definition of Done is verified.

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

Sprint 0 Verification Evidence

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

python -m compileall -q -x '(^|/).venv/' .
→ no output / success

Frozen Initial Kafka Names

Main topic: orders.events.v1

DLQ topic: orders.events.dlq.v1

Consumer group: orders-storage-consumer

These names are decisions for the current design, not permanent laws. Revisit only if new evidence creates a real reason.

What Sprint 1 Completed

Learned and demonstrated the Kafka fundamentals required by the project:

broker

record

topic

partition

key

offset

retention

replay

consumer groups

committed offsets

consumer lag

KRaft at a high level

Understood and demonstrated that Kafka behaves as a retained event log: consuming a record does not delete it, and retained records can be replayed.

Understood that ordering is guaranteed within a partition, not globally across a multi-partition topic.

Understood that a record key is used for partition selection and that using the same key can keep related events on the same partition when multiple partitions are introduced later.

Understood that record offsets identify positions within a partition, while committed offsets track the progress of a particular consumer group.

Understood that different consumer groups maintain independent progress and can consume the same retained records independently.

Understood the role of auto.offset.reset=earliest/latest when a consumer group has no committed offset.

Understood at a high level that KRaft manages Kafka cluster metadata without ZooKeeper.

Sprint 1 Implementation

Added docker-compose.yml for a local single-node Kafka broker.

Kafka image: apache/kafka:4.3.1

Kafka exposed locally on localhost:9092.

Created the topic:

orders.events.v1

Topic configuration used for Sprint 1:

Partition count: 1

Replication factor: 1

Created small Python learning experiments:

experiments/producer_experiment.py

experiments/consumer_experiment.py

The producer experiment uses confluent_kafka.Producer and demonstrates:

bootstrap.servers

produce()

record topic/key/value

flush()

The consumer experiment uses confluent_kafka.Consumer and demonstrates:

bootstrap.servers

group.id

auto.offset.reset

subscribe()

poll()

message key/value/partition/offset access

bytes decoding

consumer.close()

try/finally for resource cleanup

Sprint 1 Verification Evidence

Local broker started successfully through Docker Compose.

docker compose ps showed the broker Up with port mapping 9092:9092.

Topic creation succeeded:

orders.events.v1

Topic metadata was inspected and confirmed:

PartitionCount: 1

ReplicationFactor: 1

Partition: 0

Leader: 1

Replicas: 1

ISR: 1

Produced and consumed records successfully using Kafka CLI tools.

Inspected partition and offset metadata directly from Kafka.

Observed distinct records with identical values at different offsets, confirming that identical value content does not make records identical.

Built the topic history to more than 10 records, satisfying the Sprint 1 small-record-volume verification target.

Created and inspected the consumer group:

orders-storage-consumer

Confirmed after consumption:

CURRENT-OFFSET: 10

LOG-END-OFFSET: 10

LAG: 0

Then produced a new record and confirmed the same consumer group resumed from its committed position rather than rereading the full history.

Python producer experiment executed successfully with no error.

Verified the Python producer records directly in Kafka, including their keys, partition, and offsets.

Expected records were observed:

order-101 / created

order-102 / created

order-101 / paid

Python consumer experiment executed successfully.

Verified end-to-end flow:

Python Producer → Kafka → Python Consumer

The Python consumer displayed the expected key, value, partition, and offset fields.

Restarted the broker with:

docker compose restart broker

After restart:

broker returned to Up state

topic orders.events.v1 still existed

previously produced records were still available

records could still be replayed from earlier offsets

Therefore broker restart persistence was verified for the Sprint 1 local setup.

Sprint 1 Definition of Done Status

COMPLETE and VERIFIED.

The required Kafka fundamentals were learned and demonstrated.

A local Kafka broker is running through a clear Docker Compose command.

Topic metadata and offsets were inspected.

At least 10 records were produced/consumed during the learning experiments.

Tiny Python producer and consumer experiments were executed successfully.

Broker restart behavior and retained-record replay were verified.

Do not repeat Sprint 1 verification in the next conversation unless repository inspection shows that the expected files or configuration are missing or broken.

Repository Notes

README.md is intentionally deferred to Sprint 12 / portfolio finish.

Separate ADR / docs/decisions files are intentionally not required. Important technology decisions still need to be understood and explainable in conversation and code review.

An automatically generated src/real_time_event_driven_data_platform.egg-info/ directory appeared after editable/local project installation during Sprint 0; it was removed.

*.egg-info/ was added to .gitignore.

Sprint 1 added the local Kafka Compose configuration and the small producer/consumer experiment files listed above.

The next conversation must inspect the actual updated repository/ZIP rather than assuming these files exist solely from this state document.

Sprint 2 Objective

Build explicit, versioned event contracts before implementing the real producer.

Sprint 2 should begin with the concepts required to understand the design:

data contracts

envelope vs payload

event time vs ingestion time

schema versioning at the introductory level

Pydantic BaseModel and validation fundamentals

Then build the minimum event contract implementation required by PROJECT_MASTER_GUIDE.md.

Sprint 2 has NOT started yet.

No Pydantic experiment or Sprint 2 implementation should be assumed to exist from the previous conversation.

Intentionally Not Building Yet

Do not begin these until their planned sprints:

real project producer implementation beyond the planned contract work

reliable consumer / manual offset processing

DLQ implementation

Parquet storage pipeline

DuckDB analytical layer

schema evolution beyond the planned introductory/versioning work

observability / CI

portfolio README

Learning Workflow Reminder

For genuinely new Python libraries/APIs, use a worked-example-first approach:

complete minimal runnable example
→ explain how the pieces connect
→ explain important syntax and concepts
→ run/verify
→ learner modifies or reproduces a similar version

For incidental non-Python syntax such as YAML, Docker Compose, infrastructure configuration, or shell plumbing, provide ready-to-paste code/configuration and explain what the relevant parts do and why. Do not require the learner to reconstruct or memorize peripheral syntax.

First Step for the Next Conversation

Read PROJECT_MASTER_GUIDE.md completely.

Read LEARNING_PROFILE.md completely.

Read this PROJECT_STATE.md completely.

Read DAILY_REPORT.md.

Inspect the actual updated repository and files.

Confirm Sprint 0 and Sprint 1 evidence still exists in the repository.

Confirm Sprint 1 is COMPLETE and VERIFIED.

Confirm Sprint 2 has NOT started.

Start Sprint 2 — Versioned Event Contracts — from the concepts, beginning with:

data contracts → envelope vs payload → event time vs ingestion time → Pydantic basics

Do not assume that any Pydantic experiment shown conversationally in the previous session was created or executed.