PROJECT STATE

Last updated: 2026-08-24

Current Status

Project 4 — Real-Time Event-Driven Data Platform

Sprint 0 — Scope Freeze, Decisions, and Bootstrap: COMPLETE and VERIFIED.

Sprint 1 — Kafka Fundamentals and Local Broker: COMPLETE and VERIFIED.

Sprint 2 — Versioned Event Contracts: COMPLETE and VERIFIED.

Sprint 3 — Realistic Deterministic Producer: COMPLETE and VERIFIED.

Sprint 4 — Partitions, Keys, and Consumer Groups: IMPLEMENTATION COMPLETE; strict final verification pending one minimal reassignment observation.

Current step: finish the single remaining Sprint 4 verification item, then mark Sprint 4 COMPLETE and VERIFIED.

Do not proceed to Sprint 5 until Sprint 4 is fully verified.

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

Sprint 3 Objective

Create a realistic enough event stream to test ordering, failures, replay, and analytics without depending on an external API.

What Sprint 3 Completed

Learned and applied the producer concepts required by the project:

producer acknowledgements at a practical level

delivery callbacks and delivery-error handling

Kafka record keys and their relationship to partitioning and ordering

deterministic simulation

reproducibility with random seeds

Implemented the deterministic event generator in:

src/producer/generator.py

The generator:

accepts event_count and seed

uses an isolated random.Random(seed) instance

generates exactly the requested number of events

uses deterministic order IDs such as order-000001

uses deterministic customer IDs such as customer-000001

uses deterministic event IDs through UUID(int=event_number)

uses a fixed UTC base timestamp and deterministic timestamp progression rather than wall-clock time

creates valid Pydantic event models from the Sprint 2 contract layer

produces coherent order lifecycles

adds deterministic variation to generated data while remaining reproducible

The generated lifecycle model is intentionally small and coherent:

OrderCreated → OrderCancelled

or

OrderCreated → PaymentCompleted

or

OrderCreated → PaymentCompleted → OrderShipped

A paid order may remain paid but not yet shipped when the simulation stops or when the shipping branch is not selected.

The current simulation uses deterministic pseudo-random choices for:

whether an order proceeds to payment or cancellation

whether a paid order is shipped

item_count

amount

payment_method

cancellation reason

carrier

The generator avoids external APIs entirely.

Implemented the real Kafka producer application in:

src/producer/app.py

The producer application:

generates events through generate_events(...)

serializes each Pydantic event with model_dump_json()

uses event.order_id as the Kafka record key

publishes to orders.events.v1

connects to localhost:9092

sets acks="all" explicitly

uses a delivery callback

tracks delivery failures instead of silently printing and continuing

uses producer.poll(0) during the send loop so ready delivery callbacks are serviced during production

uses producer.flush() before completion

raises RuntimeError if messages remain pending after flush

raises RuntimeError if any delivery callback reports a failure

tracks successfully delivered events

supports graceful Ctrl+C interruption and flushes pending messages before exiting

can be stopped and immediately rerun

Sprint 3 Configuration

The producer is configurable from the command line with:

--event-count

--seed

--generation-rate

Current behavior:

generation_rate > 0 throttles the send loop to approximately that many events per second

generation_rate = 0 sends as fast as possible

negative generation_rate is rejected with ValueError

negative event_count is rejected with ValueError

event_count = 0 is allowed and represents an empty generated stream

The CLI uses argparse. The application entry point is guarded with:

if name == "main":

so importing the module does not automatically run the producer.

Sprint 3 Tests

Added:

tests/test_producer_generator.py

The Sprint 3 generator test suite contains 5 tests.

Verified:

same seed produces the same event sequence

different seeds produce a different event sequence for the tested case

generator returns exactly the requested event count

generated order lifecycles are coherent

negative event_count is rejected

The lifecycle test groups generated events by order_id and verifies legal event ordering rather than checking the stream only by visual inspection.

Sprint 3 Verification Evidence

The generator tests were run with:

python -m pytest -v tests/test_producer_generator.py

Final result:

5 passed

Deterministic-generation verification also demonstrated manually:

generate_events(event_count=20, seed=42) == generate_events(event_count=20, seed=42)
→ True

generate_events(event_count=20, seed=42) == generate_events(event_count=20, seed=99)
→ False

len(generate_events(event_count=20, seed=42))
→ 20

A generated 20-event stream was inspected and showed only coherent lifecycle sequences.

Kafka delivery-success behavior was verified through delivery callbacks. Five generated events were delivered successfully to orders.events.v1 and received concrete partition/offset acknowledgements.

Kafka delivery-failure behavior was verified deliberately by temporarily pointing the producer at localhost:9999 with a short message timeout.

Observed behavior:

connection attempts failed as expected

all 5 messages reported delivery failure through the callback

all failures were collected

the application raised:

RuntimeError: 5 messages failed delivery

The temporary failure-test broker configuration and short timeout were not retained in the normal producer configuration. Normal configuration uses localhost:9092.

Input validation was verified:

negative event_count raises ValueError

negative generation_rate raises ValueError

Graceful shutdown was verified by starting a longer producer run, interrupting it with Ctrl+C, observing the intentional interruption path without an unhandled KeyboardInterrupt traceback, flushing queued work, and then successfully starting the producer again.

Final load verification was run against the current producer implementation with:

python -m src.producer.app --event-count 1000 --seed 42 --generation-rate 0

Observed result:

Successfully delivered 1000 events

No delivery failures or RuntimeError occurred.

Sprint 3 Definition of Done Status

COMPLETE and VERIFIED.

Same seed produces the same logical event sequence.

Approximately 1,000 events were produced successfully without silent delivery errors.

Producer delivery errors were deliberately induced and were surfaced clearly as callback failures plus RuntimeError.

The producer can be stopped gracefully and rerun easily.

Generated lifecycles are coherent enough for later analytics.

No external API is required.

Do not repeat Sprint 3 verification in the next conversation unless repository inspection shows that the expected generator, producer application, tests, or configuration are missing or broken.

Sprint 3 Repository Notes

Sprint 3 added:

src/producer/generator.py

src/producer/app.py

tests/test_producer_generator.py

The next conversation must inspect the actual updated repository/ZIP rather than assuming these files exist solely from this state document.

Sprint 4 Objective

Make Kafka partitioning, per-partition ordering, consumer-group ownership, and rebalancing visible in the real project rather than treating Kafka as a black-box queue.

What Sprint 4 Completed

Changed the existing main topic orders.events.v1 from 1 partition to 3 partitions.

Verified topic metadata after the change:

Partition count: 3

Replication factor: 1

Partitions 0, 1, and 2 active on the local broker

Observed that increasing the partition count did not redistribute historical records. Partition 0 retained its existing historical offsets, while new Partitions 1 and 2 began at offset 0.

Produced deterministic events after the partition-count increase and observed key-to-partition behavior directly.

Verified repeated order_id keys remained on the same partition, including observed examples:

order-000001 -> Partition 2

order-000002 -> Partition 0

order-000005 -> Partition 1

Verified lifecycle ordering through increasing offsets inside each partition.

Confirmed the precise ordering model used by the project:

Kafka ordering is guaranteed within a partition, not globally across a multi-partition topic.

Using order_id as the Kafka record key keeps one order lifecycle on one partition under the current partitioning setup, preserving per-order ordering while allowing different orders to be processed in parallel across partitions.

Implemented the Sprint 4 consumer application in:

src/consumer/app.py

The consumer uses the real confluent-kafka Consumer API and includes:

Consumer configuration

subscribe()

poll()

message topic/partition/offset/key/value inspection

JSON event identity logging

consumer.close() in finally

on_assign callback

on_revoke callback

CLI-configurable client.id through --client-id

CLI-configurable group.id through --group-id

The consumer logs:

client/consumer identity

topic

partition

offset

key

event_id

event_type

order_id

Clarified and demonstrated the distinction:

client.id identifies a specific consumer process.

group.id determines which consumers cooperate and divide partition ownership.

The first Sprint 4 consumer run exposed incompatible historical plain-text records from Sprint 1 CLI experiments. The consumer successfully received all three partitions, then JSON parsing failed on legacy non-JSON values.

No premature malformed-message, retry, DLQ, or reliable-processing mechanism was added because those belong to later sprints.

For the Sprint 4 observational consumer, a fresh configurable group with auto.offset.reset=latest was used so the new group starts from new records rather than replaying incompatible Sprint 1 experiment history when it has no committed offsets.

Consumer Group and Rebalance Evidence

Verified one active consumer in the group received all three partitions:

consumer-a -> P0, P1, P2

Started consumer-b with a different client.id but the same group.id.

Observed a real rebalance through the Python callbacks.

Before consumer-b joined:

consumer-a -> P0, P1, P2

After consumer-b joined:

consumer-a revoked P0, P1, P2

consumer-a was reassigned P0, P1

consumer-b was assigned P2

This verified that consumers in the same group divide partition ownership instead of both processing every partition.

Verified new records were consumed according to the current partition ownership after the two-consumer assignment was established.

Understood the relationship between partitions and consumer parallelism:

with 3 partitions, at most 3 consumers in the same group can own active partitions at the same time

if the group contains more consumers than partitions, additional consumers remain idle until partition ownership becomes available

a partition is assigned to at most one consumer within the same consumer group at a time

Sprint 4 Definition of Done Status

IMPLEMENTATION COMPLETE.

The core learning objectives and Definition of Done knowledge points have been demonstrated and are understood:

why two consumers in the same group do not both process every partition

what happens when there are more consumers than partitions

the exact scope of Kafka ordering

why order_id as the record key preserves per-order ordering while allowing parallelism across different orders

key -> partition consistency was demonstrated directly

partition ownership and joining-member rebalance were demonstrated directly

One explicit PROJECT_MASTER_GUIDE verification action remains before marking Sprint 4 COMPLETE and VERIFIED:

Run two consumers in the same group, stop one consumer with Ctrl+C, and observe through the project callbacks that the remaining consumer receives the released partition(s).

The opposite membership-change direction was already demonstrated when consumer-b joined and triggered a real rebalance. Do not repeat the completed Sprint 4 verification work; perform only this remaining minimal observation for strict checklist compliance.

Sprint 4 Repository Notes

Sprint 4 added:

src/consumer/app.py

The main topic orders.events.v1 now has 3 partitions.

An existing Sprint 3 import-path inconsistency was exposed when invoking the producer as python -m src.producer.app. The current producer imports producer.generator and contracts.events as packages rooted at src, so the compatible invocation for the existing repository layout is:

PYTHONPATH=src python -m producer.app

No Sprint 3 refactor was performed because its producer logic is already COMPLETE and VERIFIED and package-layout cleanup was outside Sprint 4 scope.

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

Do not repeat Sprint 0–3 verification.

Confirm the Sprint 4 implementation exists, especially src/consumer/app.py and the three-partition topic state documented here.

Do not rebuild the Sprint 4 consumer or repeat key/partition and join-rebalance demonstrations.

Perform only the single remaining strict Sprint 4 verification item:

run two consumers in the same group

stop one consumer with Ctrl+C

observe through on_revoke/on_assign that the remaining consumer receives the released partition(s)

Then mark Sprint 4 COMPLETE and VERIFIED.

Only after that begin Sprint 5 according to PROJECT_MASTER_GUIDE.md, teaching the genuinely new offset and reliable-processing concepts before implementation.

Do not jump ahead to DLQ, Parquet, DuckDB, or later-sprint infrastructure.