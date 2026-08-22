PROJECT STATE

Last updated: 2026-08-21

Current Status

Project 4 — Real-Time Event-Driven Data Platform

Sprint 0 — Scope Freeze, Decisions, and Bootstrap: COMPLETE and VERIFIED.

Sprint 1 — Kafka Fundamentals and Local Broker: COMPLETE and VERIFIED.

Sprint 2 — Versioned Event Contracts: COMPLETE and VERIFIED.

Next sprint: Sprint 3 — Realistic Deterministic Producer.

Sprint 3 has NOT started yet.

Do not proceed beyond Sprint 3 until its Definition of Done is verified.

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

Define explicit, versioned event contracts before implementing the real producer so the project does not pass arbitrary JSON through Kafka.

What Sprint 2 Completed

Learned and clarified the concepts required for event contracts:

data contracts

envelope vs payload

schema version

contract validation

business validation

event time vs ingestion time

Pydantic BaseModel validation and serialization

discriminated unions

Implemented the Sprint 2 event contract layer in:

src/contracts/events.py

Implemented a common EventEnvelope with:

event_id as UUID

event_type restricted to the four supported core event types

schema_version explicitly restricted to version 1

occurred_at as datetime

order_id as a required non-empty string

strict validation

extra fields forbidden

Implemented the four payload models:

OrderCreatedPayload

PaymentCompletedPayload

OrderCancelledPayload

OrderShippedPayload

Implemented the four concrete event models:

OrderCreatedEvent

PaymentCompletedEvent

OrderCancelledEvent

OrderShippedEvent

Each concrete event narrows event_type to its own Literal value and validates its own payload model.

Implemented a Pydantic discriminated union keyed by event_type and a TypeAdapter so arbitrary incoming event JSON can be routed to the correct concrete event model automatically.

Implemented minimal business invariants without adding speculative fields:

required IDs and other required string fields must be non-empty

amount must be positive

item_count must be a positive integer

unknown fields are rejected

unsupported event types are rejected

unsupported schema versions are rejected

The order-created amount uses Decimal rather than float so monetary values are represented without binary floating-point precision issues.

No standalone pydantic_experiment.py was created. The Pydantic concepts were learned directly through the real Sprint 2 contract implementation instead of a disposable experiment.

Sprint 2 Tests

Added:

tests/test_event_contracts.py

The test suite contains 11 Sprint 2 tests.

Verified:

valid order_created parsing

JSON → model → JSON → model round trip

missing required field rejection

wrong type rejection

invalid amount rejection

unsupported event type rejection

unsupported schema version rejection

valid payment_completed parsing

valid order_cancelled parsing

valid order_shipped parsing

extra payload field rejection

The tests also verify that the discriminated union selects the correct concrete event model and that Pydantic returns structured ValidationError data for invalid contracts.

Sprint 2 Verification Evidence

The Sprint 2 test file was run with:

python -m pytest tests/test_event_contracts.py -v

All 11 tests passed.

Sprint 2 Definition of Done Status

COMPLETE and VERIFIED.

Every core event type has an explicit documented contract.

Every core event type has meaningful validation coverage.

Invalid data fails predictably through Pydantic ValidationError.

Validation errors are structured and inspectable through errors().

No speculative fields were added.

The required round-trip and invalid-input verification cases from PROJECT_MASTER_GUIDE.md were demonstrated successfully.

Do not repeat Sprint 2 verification in the next conversation unless repository inspection shows that the expected files, contract definitions, or tests are missing or broken.

Repository Notes

README.md is intentionally deferred to Sprint 12 / portfolio finish.

Separate ADR / docs/decisions files are intentionally not required. Important technology decisions still need to be understood and explainable in conversation and code review.

An automatically generated src/real_time_event_driven_data_platform.egg-info/ directory appeared after editable/local project installation during Sprint 0; it was removed.

*.egg-info/ was added to .gitignore.

Sprint 1 added docker-compose.yml and the small producer/consumer Kafka experiment files.

Sprint 2 added the event contract implementation under src/contracts/events.py and its verification tests under tests/test_event_contracts.py.

The next conversation must inspect the actual updated repository/ZIP rather than assuming these files exist solely from this state document.

Intentionally Not Building Yet

Do not begin these until their planned sprints:

reliable consumer / manual offset processing

DLQ implementation

Parquet storage pipeline

DuckDB analytical layer

full schema evolution beyond the version-1 contract boundary established in Sprint 2

observability / CI

portfolio README

Schema Registry and a complex compatibility framework remain intentionally out of scope.

Learning Workflow Reminder

For genuinely new Python libraries/APIs, use a worked-example-first approach when it adds learning value:

complete minimal runnable example
→ explain how the pieces connect
→ explain important syntax and concepts
→ learner implements the meaningful core logic
→ run/verify

Do not create disposable experiments or repetitive typing exercises when the concept is already understood and the same learning can happen safely in production project code.

For repetitive implementation after the concept is understood, provide the mechanical code directly rather than turning it into low-value busywork.

For incidental non-Python syntax such as YAML, Docker Compose, infrastructure configuration, or shell plumbing, provide ready-to-paste code/configuration and explain what the relevant parts do and why. Do not require the learner to reconstruct or memorize peripheral syntax.

First Step for the Next Conversation

Read PROJECT_MASTER_GUIDE.md completely.

Read LEARNING_PROFILE.md completely.

Read this PROJECT_STATE.md completely.

Read DAILY_REPORT.md.

Inspect the actual updated repository and files.

Confirm Sprint 0, Sprint 1, and Sprint 2 evidence exists in the repository.

Confirm Sprint 2 is COMPLETE and VERIFIED.

Confirm Sprint 3 has NOT started.

Then begin Sprint 3 — Realistic Deterministic Producer.

Start with the concepts required by PROJECT_MASTER_GUIDE.md before implementation:

producer acknowledgements at a practical level

delivery callback/error handling

Kafka keys

deterministic simulation

reproducibility with random seeds

Then implement the smallest realistic deterministic producer required by Sprint 3.

Do not jump ahead to reliable consumer processing, DLQ, Parquet, DuckDB, or later-sprint work before Sprint 3 is complete and verified.