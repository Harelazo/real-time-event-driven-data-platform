PROJECT STATE

Last updated: 2026-08-27

Current Status

Project 4 — Real-Time Event-Driven Data Platform

Sprint 0 — Scope Freeze, Decisions, and Bootstrap: COMPLETE and VERIFIED.

Sprint 1 — Kafka Fundamentals and Local Broker: COMPLETE and VERIFIED.

Sprint 2 — Versioned Event Contracts: COMPLETE and VERIFIED.

Sprint 3 — Realistic Deterministic Producer: COMPLETE and VERIFIED.

Sprint 4 — Partitions, Keys, and Consumer Groups: COMPLETE and VERIFIED.

Sprint 5 — Manual Offsets and At-Least-Once Semantics: COMPLETE and VERIFIED.

Sprint 6 — Validation Failures and DLQ: COMPLETE and VERIFIED.

Sprint 7 — Micro-Batched Parquet Sink: COMPLETE and VERIFIED.

Sprint 8 — Replay, Duplicate Delivery, and Deduplication: COMPLETE and VERIFIED.

Sprint 9 — DuckDB Analytics: COMPLETE and VERIFIED.

Sprint 10 — Schema Evolution: IMPLEMENTATION COMPLETE and TECHNICALLY VERIFIED.

Sprint 11 — Observability, Tests, CI, and Portability: NOT STARTED.

Sprint 12 — Replay and Backfill: NOT STARTED.

Sprint 13 — Data Quality: NOT STARTED.

Sprint 14 — Local Analytics Dashboard: NOT STARTED.

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation: NOT STARTED.

One literal Sprint 10 Definition of Done item remains intentionally deferred to Sprint 15: full compatibility-behavior documentation.

Current step: begin Sprint 11 — Observability, Tests, CI, and Portability.

Roadmap extension approved on 2026-08-27: three implementation sprints were added before the final documentation/portfolio sprint. The original final Sprint 12 was moved to Sprint 15. The new sequence after Sprint 11 is Sprint 12 Replay and Backfill, Sprint 13 Data Quality, Sprint 14 Local Analytics Dashboard, then Sprint 15 Portfolio Finish, Demo, and Interview Preparation.

Sprint 0 through Sprint 9 are fully COMPLETE and VERIFIED. Sprint 10 technical behavior is implemented and verified, but it must not be labeled fully COMPLETE and VERIFIED until the deferred compatibility documentation is completed in Sprint 15. Do not repeat completed-sprint verification unless repository inspection reveals a real regression, missing implementation, or an unproven Definition of Done item.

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

README.md is intentionally deferred to Sprint 15 / portfolio finish.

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

README.md is intentionally deferred to Sprint 15 / portfolio finish.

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

COMPLETE and VERIFIED.

The core learning objectives and Definition of Done knowledge points have been demonstrated and are understood:

why two consumers in the same group do not both process every partition

what happens when there are more consumers than partitions

the exact scope of Kafka ordering

why order_id as the record key preserves per-order ordering while allowing parallelism across different orders

key -> partition consistency was demonstrated directly

partition ownership and joining-member rebalance were demonstrated directly

Final leave/reassignment verification was also demonstrated directly with two consumers in the same group:

consumer-a initially owned P0, P1, P2

consumer-b joined and received P2 while consumer-a was reassigned P0, P1

consumer-b was stopped with Ctrl+C and revoked P2

consumer-a then revoked P0, P1 and was reassigned P0, P1, P2

This satisfies the remaining PROJECT_MASTER_GUIDE verification requirement: when a group member leaves, the released partition is reassigned to the remaining consumer through a real rebalance.

Sprint 4 Repository Notes

Sprint 4 added:

src/consumer/app.py

The main topic orders.events.v1 now has 3 partitions.

An existing Sprint 3 import-path inconsistency was exposed when invoking the producer as python -m src.producer.app. The current producer imports producer.generator and contracts.events as packages rooted at src, so the compatible invocation for the existing repository layout is:

PYTHONPATH=src python -m producer.app

No Sprint 3 refactor was performed because its producer logic is already COMPLETE and VERIFIED and package-layout cleanup was outside Sprint 4 scope.

Sprint 5 Objective

Understand Kafka consumer reliability semantics through manual offset control and real crash/restart behavior.

What Sprint 5 Completed

Learned and clarified the reliability concepts required by the project:

consumer position

committed offset

automatic commit

manual commit

at-most-once processing

at-least-once processing

replay after crash

commit-before-process vs process-before-commit

Clarified that the consumer's current in-memory position and the consumer group's committed Kafka checkpoint are different concepts.

Clarified that when a consumed record at offset 42 is committed, Kafka stores the next offset to consume, conceptually 43.

Confirmed the intended reliable-processing order for the current project:

poll

process

commit

Modified the real Sprint 4 consumer in:

src/consumer/app.py

Disabled automatic commits with:

enable.auto.commit = False

Added explicit manual commits only after successful processing using:

consumer.commit(message=message, asynchronous=False)

Used synchronous manual commits intentionally in Sprint 5 so commit completion and crash timing remain explicit and easy to reason about. Throughput optimization was intentionally deferred.

Refactored the existing key decoding, JSON parsing, and event logging into a small real processing function:

process_message(message, client_id)

This keeps the consumer flow visible and simple without adding a processor framework, class hierarchy, retry abstraction, or other premature structure.

The real consumer flow is now conceptually:

poll

optional crash before processing

process_message

optional crash after processing / before commit

manual commit

optional crash after commit

Implemented deliberate failure injection at all three Sprint 5 positions required by the Master Guide:

before processing

after processing but before commit

after commit

Added CLI-controlled failure flags using argparse action="store_true":

--crash-before-processing

--crash-after-processing

--crash-after-commit

At-Least-Once Verification Evidence

Used a dedicated consumer group for the Sprint 5 failure experiment:

sprint5-at-least-once

First ran the consumer normally so the group established a real committed checkpoint.

Observed successfully processed records on Partition 2 including offsets 16 and 17.

Then ran the same consumer group with:

--crash-after-processing

Observed the consumer process and print the Kafka record at:

partition=2

offset=18

The consumer then terminated deliberately with:

RuntimeError: Crash after processing

The crash occurred after process_message() and before consumer.commit(), so the offset for that processed record had not been committed.

Restarting the same consumer group without producing a new record demonstrated replay of the uncommitted Kafka record. This provides the Sprint 5 evidence that processing before commit can cause the same record to be delivered again after a crash.

The experiment therefore demonstrated the core at-least-once tradeoff used by the project:

processing can happen more than once

an uncommitted record can replay after restart

duplicate processing is possible

possible duplicates are accepted in preference to silently losing an event

The project does not claim exactly-once semantics.

Clarified that deterministic producer runs can reuse logical event_id values. For the replay experiment, Kafka partition plus offset is therefore the strongest record identity for proving replay of the same Kafka record.

The additional before-processing and after-commit failure injection points were implemented in the real consumer so the failure model is explicit. Repetitive terminal experiments were intentionally not performed after the core replay behavior and semantics were already understood and the Definition of Done evidence had been obtained.

Sprint 5 Testing and Verification

An initial test run with:

python -m pytest -q

failed during collection because of the already-known Sprint 3 package/import-path inconsistency:

tests import src.producer.generator

src/producer/generator.py imports contracts.events as a package rooted at src

Observed error:

ModuleNotFoundError: No module named 'contracts'

This was not introduced by Sprint 5 and did not indicate a reliability regression. No import/package refactor was performed because cleanup remains outside the current scope and there was no blocking red flag.

The full existing test suite was then run using the repository-compatible src-root invocation:

PYTHONPATH=src python -m pytest -q

All tests passed.

Sprint 5 Documentation Decision

PROJECT_MASTER_GUIDE.md suggests recording the failure experiment in something such as docs/failure-semantics.md.

A separate failure-semantics document was intentionally not created. The project currently records implementation progress, learning evidence, decisions, and sprint verification in DAILY_REPORT.md and PROJECT_STATE.md.

Separate documentation files should be added only when they provide real ongoing project or portfolio value rather than mechanically documenting every learned concept.

Sprint 5 Definition of Done Status

COMPLETE and VERIFIED.

The student can explain why commit timing matters.

The difference between at-most-once and at-least-once processing is understood.

The student can explain why processing before commit can create duplicate processing.

The student can explain why committing before processing can create message loss.

Automatic commits are disabled.

Manual commits occur only after successful processing.

Failure injection exists before processing, after processing/before commit, and after commit.

Replay after a crash before commit was demonstrated with the real Kafka consumer.

No exactly-once claim exists.

Deduplication was not implemented prematurely.

Parquet and Kafka transactions were not introduced.

The existing test suite passes with the repository-compatible PYTHONPATH=src invocation.

Do not repeat Sprint 5 crash/restart verification in the next conversation unless repository inspection reveals a real regression or missing implementation.

Sprint 5 Repository Notes

Sprint 5 modified:

src/consumer/app.py

The consumer now includes:

manual offset commits

process_message()

--crash-before-processing

--crash-after-processing

--crash-after-commit

The existing producer/package import-path inconsistency remains intentionally unchanged. Compatible invocations continue to use src as the package root where required, including:

PYTHONPATH=src python -m producer.app

PYTHONPATH=src python -m pytest -q

Do not perform an import/package refactor solely for cleanup unless a later sprint exposes a genuine blocking problem or red flag.

Sprint 6 Objective

Ensure poison messages neither crash the consumer forever nor disappear silently.

Sprint 6 Status

COMPLETE and VERIFIED.

What Sprint 6 Completed

Resolved the pre-existing DLQ naming inconsistency before creating any topic.

Earlier frozen project decision in this state:

orders.events.dlq.v1

Alternate name appearing in the Sprint 6 text of PROJECT_MASTER_GUIDE.md:

order-events-dlq-v1

The project preserved the earlier frozen dotted naming convention already used by the main topic:

orders.events.v1

Canonical DLQ topic for the current design:

orders.events.dlq.v1

Only one DLQ topic was created. No second naming convention was introduced.

Learned and clarified the Sprint 6 reliability concepts before implementation:

DLQ pattern

poison messages

validation failures

recoverable vs non-recoverable failures

preserving source Kafka metadata

why invalid data and infrastructure failures are different categories

why a DLQ must not become a generic exception bucket

why source offsets can be committed only after the poison record is safely published to the DLQ

Clarified the poison-message failure mode:

Kafka can successfully deliver a record whose payload can never satisfy the application contract.

Retrying the same malformed or permanently invalid record does not make it valid.

Without a safe poison-message path, such a record can repeatedly fail and block later valid records on the same partition.

Sprint 6 Implementation

Modified the real consumer in:

src/consumer/app.py

Connected the Sprint 2 Pydantic event contract layer to the real consumer.

The consumer now validates incoming Kafka values through:

event_adapter.validate_json(message.value())

rather than relying only on json.loads().

This means the consumer now checks both:

valid JSON syntax

and

valid event contract semantics

The returned value is the correct Pydantic event model selected by the existing event_type discriminated union.

Updated event field access from dictionary indexing to Pydantic model attributes for:

event_id

event_type

order_id

Added explicit Pydantic ValidationError handling for poison data.

The DLQ path intentionally catches only ValidationError rather than using a generic:

except Exception

This preserves the distinction between permanently invalid event data and unrelated application/infrastructure failures.

Added the canonical DLQ topic constant:

orders.events.dlq.v1

Added a confluent-kafka Producer inside the consumer application so invalid source records can be published to the DLQ.

Implemented:

build_dlq_record(message, error)

The DLQ record preserves:

original_payload

validation_error

source_topic

source_partition

source_offset

failed_at

The original payload is decoded using UTF-8 with errors="replace" so malformed payloads remain inspectable instead of causing a second decoding failure while creating the DLQ record.

The failure timestamp is stored as an ISO 8601 UTC timestamp.

Implemented:

publish_to_dlq(producer, dlq_record)

The DLQ record is serialized to JSON and published to:

orders.events.dlq.v1

Added a confluent-kafka delivery callback so DLQ publication is not treated as successful merely because produce() accepted the record into the local producer queue.

Used producer.flush() to wait for outstanding delivery work.

The helper raises RuntimeError when:

DLQ publication does not complete

Kafka reports a delivery error

delivery is not confirmed

The invalid-record flow is now:

poll

process_message

ValidationError

build_dlq_record

publish_to_dlq

wait for confirmed DLQ delivery

commit the original source message synchronously

continue to the next Kafka record

The normal valid-record flow remains:

poll

process_message

optional Sprint 5 crash-after-processing injection

manual synchronous source commit

optional Sprint 5 crash-after-commit injection

The critical reliability ordering is:

validation fails

DLQ publication attempted

DLQ delivery confirmed

source offset committed

If DLQ publication fails, the exception occurs before consumer.commit(), so the original source offset is not committed.

This preserves the Sprint 5 at-least-once safety principle and prevents a poison record from disappearing when the quarantine path itself has an infrastructure failure.

No generic retry framework was added.

No automatic DLQ replay service was added.

No DLQ UI was added.

No Parquet, DuckDB, deduplication, schema evolution, Kafka transactions, or later-sprint infrastructure was introduced.

Sprint 6 Verification Evidence

Created exactly one DLQ topic:

orders.events.dlq.v1

Local topic configuration used for Sprint 6:

Partition count: 1

Replication factor: 1

Used the dedicated verification consumer group:

sprint6-verification

Consumer client id:

sprint6-consumer

The verification consumer was assigned all three source partitions:

orders.events.v1[0]

orders.events.v1[1]

orders.events.v1[2]

Performed one focused Definition-of-Done verification sequence containing exactly three invalid records followed by one valid record.

All four records used the same Kafka key:

order-sprint6

This intentionally kept the verification sequence on the same partition so the experiment directly proved that poison data did not permanently block a valid record behind it.

Observed:

partition=0 offset=2367

malformed JSON

Result:

published to DLQ

DLQ delivery confirmed

source record committed

Observed:

partition=0 offset=2368

valid JSON with missing required payload.customer_id

Result:

published to DLQ

DLQ delivery confirmed

source record committed

Observed:

partition=0 offset=2369

unsupported schema_version=2

Result:

published to DLQ

DLQ delivery confirmed

source record committed

Observed immediately after the three poison records:

partition=0 offset=2370

valid order_created event

event_id=33333333-3333-3333-3333-333333333333

order_id=order-sprint6

Result:

processed normally by the main consumer

The real consumer output showed:

DLQ record published and source committed: partition=0 offset=2367

DLQ record published and source committed: partition=0 offset=2368

DLQ record published and source committed: partition=0 offset=2369

consumer=sprint6-consumer topic=orders.events.v1 partition=0 offset=2370 key=order-sprint6 event_id=33333333-3333-3333-3333-333333333333 event_type=order_created order_id=order-sprint6

Consumed exactly three records from orders.events.dlq.v1 and confirmed that each record preserved the required debugging metadata.

DLQ record for source offset 2367 contained the malformed original payload and a Pydantic json_invalid error.

DLQ record for source offset 2368 contained the original JSON and a missing-field error for:

order_created.payload.customer_id

DLQ record for source offset 2369 contained the original JSON and a literal validation error showing that schema_version must be 1 and the supplied value was 2.

Each DLQ record contained:

original_payload

validation_error

source_topic=orders.events.v1

source_partition=0

source_offset

failed_at

The verification therefore demonstrated this real same-partition sequence:

malformed JSON
→ DLQ

missing required field
→ DLQ

unsupported schema version
→ DLQ

following valid event
→ processed normally

This proved that invalid events are traceable, poison records do not create an infinite processing loop, and valid records behind poison data continue to flow.

Sprint 6 Testing and Verification

A plain test invocation:

python -m pytest -q

reproduced the already-known package/import-path inconsistency:

ModuleNotFoundError: No module named 'contracts'

This was not introduced by Sprint 6 and did not indicate a new consumer/DLQ regression.

No import/package refactor was performed because the project already has a documented repository-compatible invocation and there is still no blocking red flag that justifies scope expansion.

The full existing test suite was run with:

PYTHONPATH=src python -m pytest -q

Result:

16 passed in 0.04s

A repeated run also passed:

16 passed in 0.03s

No additional Sprint 4 or Sprint 5 verification was repeated.

No extra terminal experiment matrix was performed after the Sprint 6 Definition of Done was demonstrated.

Sprint 6 Definition of Done Status

COMPLETE and VERIFIED.

Invalid contract events are traceable in orders.events.dlq.v1.

Malformed JSON is quarantined instead of creating a permanent processing loop.

Missing required contract fields are quarantined.

Unsupported schema versions are quarantined.

DLQ records preserve enough original source data and Kafka metadata to debug the failure.

The source offset is committed only after confirmed DLQ publication.

A DLQ publication failure occurs before the source commit and therefore cannot silently discard the source record.

Only Pydantic ValidationError is routed through the poison-data DLQ path; the implementation does not use a generic except Exception bucket for invalid-data handling.

Three poison records on the same partition did not prevent the valid record immediately behind them from being processed.

No generic retry framework, replay service, Parquet sink, DuckDB layer, deduplication, or other later-sprint work was introduced.

The existing project test suite passes with the repository-compatible PYTHONPATH=src invocation.

Do not repeat Sprint 6 poison-message/DLQ verification in the next conversation unless repository inspection reveals a real regression, missing implementation, or an unproven Definition of Done requirement.

Sprint 6 Repository Notes

Sprint 6 modified:

src/consumer/app.py

The consumer now includes:

Pydantic contract validation through event_adapter.validate_json()

ValidationError classification for poison data

DLQ topic constant orders.events.dlq.v1

DLQ Producer

build_dlq_record()

publish_to_dlq()

delivery confirmation before source commit

manual source commit after successful normal processing

manual source commit after confirmed DLQ publication for invalid contract data

The existing package/import-path inconsistency remains intentionally unchanged.

Repository-compatible commands continue to use src as the package root where required, including:

PYTHONPATH=src python -m producer.app

PYTHONPATH=src python -m pytest -q

Do not perform an import/package refactor solely for cleanup unless a later sprint exposes a genuine blocking problem or red flag.

Sprint 7 — Micro-Batched Parquet Sink

Status

COMPLETE and VERIFIED.

Sprint 7 Objective

Replace temporary processing with durable analytical storage while learning micro-batching, Parquet, file publishing, and commit boundaries.

What Sprint 7 Learned

Parquet as a durable analytical file format.

Columnar storage and why it is appropriate for analytical workloads.

Micro-batching and why one-file-per-event creates a small-files problem.

Stable analytical schemas across heterogeneous event types.

The difference between Kafka partitions and Parquet/data partitions.

Atomic local file publishing through temporary files and rename.

The relationship between durable output and Kafka offset commits.

The rule that Kafka committed positions represent the next offset to consume.

Why buffered data is not yet safely processed:

BUFFERED != DURABLY PUBLISHED

And therefore:

Kafka offsets must not advance until the corresponding batch has been durably published.

Sprint 7 Implementation

Added:

src/storage/parquet_sink.py

Implemented a stable Parquet sink schema with PyArrow.

The analytical schema includes the shared event envelope fields:

event_id

event_type

schema_version

occurred_at

order_id

It also includes the event-specific payload fields used by the current contracts:

customer_id

amount

currency

item_count

payment_method

transaction_id

reason

carrier

tracking_id

It also adds ingestion / Kafka metadata:

kafka_topic

kafka_partition

kafka_offset

ingested_at

event_date

The sink schema is explicit rather than inferred independently per batch so all Parquet files use a stable type layout.

Monetary amount remains Decimal-based and is written as an Arrow decimal type rather than being converted to float.

event_date is derived from occurred_at rather than ingestion wall-clock time.

Implemented event normalization so all validated Pydantic event variants become rows with the same analytical column set.

Implemented conversion from normalized Python rows to a PyArrow Table.

Implemented local durable publishing through:

normalized rows
-> PyArrow Table
-> data/temp temporary file
-> successful Parquet write
-> atomic rename
-> final published Parquet path

The final initial storage layout is:

data/bronze/order_events/event_date=YYYY-MM-DD/batch_<uuid>.parquet

The initial dataset is partitioned only by event_date.

No event_type, hour, customer, order, or Kafka-partition over-partitioning was introduced.

UUID-based file names are used so publish names are collision-safe across flushes and process restarts.

Temporary and incomplete work is kept under:

data/temp/

Published analytics data is kept separately under:

data/bronze/order_events/

This means incomplete temporary files are not part of the analytical dataset.

Added:

src/consumer/batch.py

Implemented MicroBatch.

The batch tracks:

normalized rows waiting for durable storage

and

the next safe Kafka offset per (topic, partition)

For example, if a durable batch contains partition 0 through offset 2377, the safe committed position is 2378.

The micro-batch uses a clear flush policy based on:

maximum records: 100

maximum wait: 5 seconds

This prevents one-file-per-event output while also preventing a low-traffic partial batch from remaining in memory indefinitely.

Updated:

src/consumer/app.py

Valid-event flow now behaves as:

poll
-> Pydantic validation
-> normalize event
-> add to MicroBatch
-> flush when policy triggers
-> publish Parquet durably
-> commit safe next offsets for every Kafka partition represented in the batch
-> clear batch

The consumer no longer commits every valid event immediately after temporary processing.

Batch commits use explicit TopicPartition positions because a single micro-batch can contain records from multiple Kafka partitions.

The batch commit positions are tracked independently per partition.

Sprint 7 Commit / Failure Semantics

The required success order is:

write temporary Parquet
-> complete successful write
-> atomically publish final file
-> commit Kafka offsets
-> clear in-memory batch

The implementation intentionally does not do:

commit
-> publish Parquet

because that could silently lose data if the process failed after commit but before durable publication.

The implementation also intentionally does not clear the batch before a successful source commit.

If Parquet publishing fails:

no Kafka source commit is performed

the pending batch is not cleared

therefore replay remains possible

The project still intentionally provides:

at-least-once semantics

It does not claim:

exactly-once semantics

A failure after a Parquet file has been published but before the Kafka offset commit may cause the same logical events to be replayed and written again.

That duplicate behavior is intentionally left visible for Sprint 8 rather than hidden by premature exactly-once machinery.

Sprint 7 DLQ Interaction

Sprint 7 introduced an important commit-boundary interaction with the existing Sprint 6 DLQ logic.

A poison record must not be allowed to commit past earlier valid records from the same partition that are still only buffered in RAM.

Therefore pending valid batch data must become durable before a later poison record can safely advance the partition source position through the existing DLQ path.

The canonical DLQ topic remains:

orders.events.dlq.v1

No DLQ replay service or generic retry framework was introduced.

Sprint 7 Tests

Added:

tests/test_parquet_sink.py

The Sprint 7 tests verify:

successful publish creates readable Parquet

published Parquet uses the expected stable schema

Kafka metadata is preserved in the analytical rows

file names are collision-safe

next offsets are tracked independently per Kafka partition

10,000 events with a 100-record batch size do not create one file per event

temporary / incomplete files stay outside the published dataset

injected Parquet write failure does not call Kafka commit

injected Parquet write failure leaves the pending batch intact

The full repository-compatible test command is:

PYTHONPATH=src python -m pytest -q

Verified result after Sprint 7:

22 passed

The known package/import-path issue remains unchanged:

python -m pytest -q

without PYTHONPATH=src may still fail with:

ModuleNotFoundError: No module named 'contracts'

This remains a known repository/package-layout issue and was not refactored because Sprint 7 did not expose a blocking reason to expand scope.

Sprint 7 Integration Verification

Performed one focused end-to-end verification rather than a large terminal experiment matrix.

Before the verification, generated local sink output was cleared with:

rm -rf data/bronze data/temp

Started the consumer with:

PYTHONPATH=src python -m consumer.app
--client-id sprint7-consumer
--group-id sprint7-verification

The consumer was assigned all three partitions:

orders.events.v1[0]

orders.events.v1[1]

orders.events.v1[2]

The current consumer uses:

auto.offset.reset=latest

Therefore the consumer was started before the producer for the focused verification.

Produced exactly 12 deterministic events with:

PYTHONPATH=src python -m producer.app
--event-count 12
--seed 77
--generation-rate 0

Producer output:

Successfully delivered 12 events

The consumer received all 12 records across the three Kafka partitions.

Observed records included:

partition 0 offsets 2371 through 2377

partition 1 offsets 6 through 7

partition 2 offsets 19 through 21

After the time-based batch policy triggered, the consumer printed:

Batch published and committed: records=12 files=1 positions=orders.events.v1[0]=2378, orders.events.v1[1]=8, orders.events.v1[2]=22

This verified next-offset commit semantics directly:

partition 0 last durable record offset 2377 -> committed position 2378

partition 1 last durable record offset 7 -> committed position 8

partition 2 last durable record offset 21 -> committed position 22

Exactly one final Parquet file was created for the 12-event batch:

data/bronze/order_events/event_date=2026-01-01/batch_4b051b80-a26a-46a1-972a-61f29f5dd2c5.parquet

The event_date partition is 2026-01-01 because the deterministic producer uses that event-time date; it is intentionally not based on the wall-clock date of the verification session.

The generated Parquet file was read back successfully with PyArrow.

Observed:

parquet_files=1

rows=12

total_rows=12

Stored Kafka offsets were:

6

7

2371

2372

2373

2374

2375

2376

2377

19

20

21

These offsets are not expected to form one global sequence because Kafka offsets are local to each partition.

The focused experiment therefore proved the complete Sprint 7 path:

Producer
-> Kafka
-> Consumer
-> Pydantic validation
-> normalization
-> MicroBatch
-> Parquet
-> durable atomic publication
-> partition-aware Kafka offset commit

Sprint 7 Definition of Done Status

COMPLETE and VERIFIED.

The required path works:

Producer
-> Kafka
-> Consumer
-> Parquet

Successful flush produces readable Parquet.

Injected file write failure does not commit source offsets.

Injected file write failure does not clear the pending batch.

Temporary / incomplete files are not treated as final analytical data.

The implementation does not use one Parquet file per event.

The 10,000-event unit verification produced 100 Parquet files with a 100-record batch size rather than 10,000 files.

File names are collision-safe.

The initial data layout is simple and explainable:

data/bronze/order_events/event_date=YYYY-MM-DD/batch_<uuid>.parquet

The relationship between batch durability and Kafka commit boundaries was learned, implemented, and verified.

No silent data-loss behavior was observed in the tested sink-failure case.

Sprint 7 Scope Discipline

Did not add object storage or S3.

Did not add Iceberg or Delta Lake.

Did not add a compaction service.

Did not add benchmark-driven optimization.

Did not add Kafka transactions.

Did not claim exactly-once processing.

Did not add Redis or another deduplication store.

Did not add Schema Registry.

Did not add a DLQ replay service.

Did not add Kubernetes or cloud services.

Did not add general DuckDB analytics.

Did not perform an import/package refactor solely for cleanup.

Sprint 7 Repository Notes

Sprint 7 added / modified the following core files:

src/storage/parquet_sink.py

src/consumer/batch.py

src/consumer/app.py

tests/test_parquet_sink.py

The existing canonical main topic remains:

orders.events.v1

with three partitions.

The canonical DLQ topic remains:

orders.events.dlq.v1

The project remains ZERO COST and local-first.

Historical Status Snapshot Before Sprint 10

This block is retained as historical context from the pre-Sprint-10 state. The authoritative current status is the Current Status section at the top of this file and the final Current Project Status section near the end.

At this historical checkpoint:

Sprint 0 — Scope Freeze, Decisions, and Bootstrap: COMPLETE and VERIFIED.

Sprint 1 — Kafka Fundamentals and Local Broker: COMPLETE and VERIFIED.

Sprint 2 — Versioned Event Contracts: COMPLETE and VERIFIED.

Sprint 3 — Realistic Deterministic Producer: COMPLETE and VERIFIED.

Sprint 4 — Partitions, Keys, and Consumer Groups: COMPLETE and VERIFIED.

Sprint 5 — Manual Offsets and At-Least-Once Semantics: COMPLETE and VERIFIED.

Sprint 6 — Validation Failures and DLQ: COMPLETE and VERIFIED.

Sprint 7 — Micro-Batched Parquet Sink: COMPLETE and VERIFIED.

Sprint 8 — Replay, Duplicate Delivery, and Deduplication: COMPLETE and VERIFIED.

Sprint 9 — DuckDB Analytics: COMPLETE and VERIFIED.

The next planned step at that checkpoint was Sprint 10 — Schema Evolution.

Sprint 8 Objective

Turn duplicates into a measured, intentional, and explainable system behavior while keeping the ingestion layer explicitly at-least-once.

What Sprint 8 Completed

Learned and clarified the identity and delivery concepts required for duplicate handling:

logical event identity

producer duplicate

duplicate delivery

replay

raw / Bronze fidelity

Curated semantics

Clarified the project data-flow model:

Kafka
= retained event transport / log

MicroBatch
= temporary in-memory grouping before durable storage

Parquet / Bronze
= persistent analytical storage of captured occurrences, including legitimate duplicate occurrences

DuckDB / Curated
= downstream analytical view that exposes one logical event per event_id

The project continues to use:

at-least-once ingestion

plus downstream deduplication

The project does not claim exactly-once semantics.

Sprint 8 Event Identity Red Flag and Fix

Repository inspection before implementation found a real correctness issue in the deterministic producer.

Before Sprint 8, event_id was derived only from event_number with:

UUID(int=event_number)

This meant two different deterministic datasets produced with different seeds could reuse the same event_id for different logical events.

That was not acceptable once event_id became the canonical deduplication key.

The generator was changed so event IDs are deterministic but dataset-specific using UUID5 derived from:

seed

event_number

The intended semantics are now:

same seed + same event number
-> same event_id

different seed / different logical generated event
-> different event_id

intentional duplicate delivery
-> deliberately reuse the exact same event_id

Added automated verification that event IDs from two different deterministic seeds do not overlap in the tested scenario.

Producer Dirty Mode

Updated:

src/producer/app.py

Added a focused dirty-mode capability:

--duplicate-first-event

The producer still generates the requested number of logical events, but dirty mode can deliberately send the first logical event twice.

Example semantics:

5 generated logical events
-> 6 Kafka deliveries
-> 5 unique event_ids
-> 1 intentional producer duplicate

The duplicate is created at the delivery layer rather than inside the generator so the generator continues to represent logical business events while the producer can simulate duplicate delivery behavior.

Added:

tests/test_producer_app.py

The producer test verifies:

requested logical event count remains unchanged

delivery count increases by one in dirty mode

the duplicated records reuse the same event_id

unique logical event count remains unchanged

Producer Duplicate Integration Verification

Performed one focused Kafka / Parquet verification for intentional producer duplicates.

Started a dedicated consumer group before the producer because the current consumer uses:

auto.offset.reset=latest

Ran the producer with:

--event-count 5

--seed 808

--generation-rate 0

--duplicate-first-event

Producer output confirmed:

Dirty mode enabled: duplicating event_id=ef70f5fd-1add-5b5a-b388-a08956c16075

Successfully delivered 6 events

The consumer received six Kafka records and published them in one durable batch.

The duplicated logical event was observed at two different Kafka offsets:

orders.events.v1 partition 2 offset 22

event_id=ef70f5fd-1add-5b5a-b388-a08956c16075

orders.events.v1 partition 2 offset 23

event_id=ef70f5fd-1add-5b5a-b388-a08956c16075

This proves the producer-duplicate distinction:

same logical event_id

different Kafka record identity / offset

The resulting Parquet file was read successfully.

Observed duplicate metrics:

raw_count=6

unique_event_count=5

duplicate_count=1

This directly verifies that Bronze can intentionally contain duplicate logical events.

Replay Failure Boundary

Updated:

src/consumer/app.py

Added the focused failure hook:

--crash-after-publish-before-commit

The hook is located at the required Sprint 8 boundary:

publish_rows(rows)
-> durable Parquet publication succeeds
-> injected crash
-> Kafka source offsets are not committed

This models the classic at-least-once replay window:

Parquet remembers the captured occurrence

Kafka consumer-group progress does not advance

After restart with the same group, Kafka can deliver the uncommitted record again

The replayed occurrence can therefore be written again to Bronze

This is intentional at-least-once behavior and is not described as exactly-once.

Updated:

tests/test_parquet_sink.py

Added automated failure-semantics coverage proving that when the crash is injected after successful publication and before commit:

Parquet publication was reached successfully

Kafka commit was not called

the pending batch was not cleared before the crash

Sprint 5 already demonstrated real Kafka replay of an uncommitted source record. Sprint 8 adds the durable-Parquet-before-commit failure boundary required to connect that replay behavior to duplicate Bronze rows.

Bronze Semantics

Bronze remains the faithful persistent capture layer at:

data/bronze/order_events/event_date=YYYY-MM-DD/

Bronze is allowed to contain more than one row for the same logical event_id.

This can happen because of:

intentional producer duplicate delivery

replay after a durable write succeeds but Kafka source progress was not committed

Bronze does not attempt to hide these occurrences or pretend ingestion is exactly-once.

Curated Deduplication

Added:

src/curated/dedup.py

DuckDB is used only as required by Sprint 8 to expose analytical views directly over the Bronze Parquet dataset.

The module creates:

bronze_order_events

A DuckDB view over the persisted Bronze Parquet files without deduplication.

curated_order_events

A DuckDB view that returns one logical event per event_id.

Deduplication uses a window function with:

ROW_NUMBER()

PARTITION BY event_id

The selected occurrence is deterministic.

The ordering was refined to express the intended semantics clearly:

first captured occurrence wins

with Kafka metadata used as deterministic tie-break information where necessary.

The effective ordering is based first on:

ingested_at

then Kafka partition / offset metadata.

This means a later replay occurrence does not replace an earlier occurrence merely because it was processed later.

The key semantic rule is:

same event_id arriving again
= duplicate occurrence of the same logical event

A true new business event should have a new event_id rather than being treated as an updated version of the old event.

Sprint 8 Duplicate Metrics

Implemented and tested the required minimum metrics:

raw_count

unique_event_count

duplicate_count

The relationship is:

duplicate_count = raw_count - unique_event_count

Added:

tests/test_curated_dedup.py

The curated test constructs a focused deterministic scenario containing:

one producer-style duplicate

same logical event_id with different Kafka offsets

one replay-style duplicate

same logical event_id with the same Kafka partition and offset but a later ingested_at

one additional unique logical event

The test scenario contains:

5 Bronze rows

3 unique logical event IDs

2 duplicate occurrences

Verified metrics:

raw_count=5

unique_event_count=3

duplicate_count=2

The test verifies that curated_order_events returns exactly three rows.

It also compares the complete expected unique event_id set to the event IDs returned by the curated view.

This is the Sprint 8 no-data-loss check:

duplicate occurrences are removed from the curated result

all unique logical event IDs remain present

DuckDB Timezone Dependency Adjustment

During the first curated test run, DuckDB successfully reached result fetching but Python conversion of timezone-aware timestamps required pytz.

Observed failure:

Required module 'pytz' failed to import

ModuleNotFoundError: No module named 'pytz'

Installed pytz and added it to pyproject.toml dependencies so the environment requirement is explicit and reproducible.

Sprint 8 Test Progression

The canonical repository-compatible test command remains:

PYTHONPATH=src python -m pytest -q

Test progression during Sprint 8:

22 passed at Sprint 7 completion

23 passed after event_id correctness coverage

24 passed after producer dirty-mode coverage

25 passed after replay failure-boundary coverage

26 passed after curated deduplication coverage and the pytz dependency adjustment

Final verified result:

26 passed

The known import-path behavior remains unchanged:

PYTHONPATH=src python -m pytest -q

is the canonical command.

No package/import refactor was performed solely for cleanup.

Sprint 8 Definition of Done Status

COMPLETE and VERIFIED.

Bronze can contain duplicates intentionally.

Verified directly through the producer dirty-mode Kafka / Parquet integration run.

Curated data returns one logical event per event_id.

Verified through the DuckDB curated test.

Producer duplicate behavior is independently covered.

Replay-related duplicate behavior is supported by the existing at-least-once replay semantics plus the newly tested crash boundary after durable Parquet publication and before Kafka commit.

The no-data-loss check for unique logical event IDs passes in the curated test scenario.

The required duplicate metrics exist and are tested:

raw_count

unique_event_count

duplicate_count

Documentation explicitly describes the system as:

at-least-once

downstream deduplication

Documentation does not describe the implementation as exactly-once.

Sprint 8 Scope Discipline

Did not add Redis deduplication state.

Did not add Kafka transactions.

Did not add distributed locks.

Did not add a new database solely to hide duplicate raw rows.

Did not add S3 / object storage.

Did not add Iceberg or Delta Lake.

Did not add a compaction service.

Did not add Schema Registry.

Did not add Kubernetes or cloud services.

Did not start the broader Sprint 9 analytical product.

Did not build a dashboard or BI layer.

Did not perform an import/package refactor solely for cleanup.

Sprint 8 Repository Notes

Sprint 8 added / modified the following core files:

src/producer/generator.py

src/producer/app.py

src/consumer/app.py

src/curated/dedup.py

tests/test_producer_generator.py

tests/test_producer_app.py

tests/test_parquet_sink.py

tests/test_curated_dedup.py

pyproject.toml

The canonical main Kafka topic remains:

orders.events.v1

with three partitions.

The canonical DLQ topic remains:

orders.events.dlq.v1

The project remains ZERO COST and local-first.

Current End-to-End Mental Model

The platform currently works as:

Producer generator
-> creates deterministic logical order events

Producer
-> publishes events to Kafka and can intentionally duplicate a logical event for failure testing

Kafka
-> retained event transport with partition-local offsets and consumer-group progress

Consumer
-> validates records, handles poison data through the DLQ, batches valid records, and controls commit boundaries

MicroBatch
-> temporarily groups valid events in memory and tracks safe next offsets by Kafka partition

Parquet / Bronze
-> durably stores analytical rows, including duplicate logical occurrences when at-least-once replay or intentional duplicate delivery creates them

DuckDB / Curated
-> exposes one logical event per event_id and duplicate metrics for downstream analytics

The next architectural step is no longer basic ingestion correctness. The pipeline is now ready to prove that the stored event stream creates a useful analytical data product.

Sprint 9 Objective

Sprint 9 — DuckDB Analytics

Expected time from PROJECT_MASTER_GUIDE.md:

3–5 hours

Objective:

Prove the event stream creates a useful data product and learn query-on-files without repeating the PostgreSQL warehouse architecture.

Sprint 9 Result

COMPLETE and VERIFIED.

Final repository-compatible test command:

PYTHONPATH=src python -m pytest -q

Final result:

31 passed

Sprint 9 Starting Point

Sprint 8 had already established the analytical storage semantics required for Sprint 9:

Bronze Parquet is the faithful persisted event-occurrence layer.

Bronze may contain duplicate logical occurrences under at-least-once ingestion semantics.

src/curated/dedup.py exposes:

bronze_order_events

curated_order_events

Curated deduplication uses event_id and keeps one logical event per event_id.

The retained duplicate occurrence is chosen deterministically using:

ingested_at

then Kafka partition

then Kafka offset

The existing duplicate metrics remain:

raw_count

unique_event_count

duplicate_count

Sprint 9 Correctness Red Flag Found Before Lifecycle Analytics

A real identity problem was found before lifecycle reconstruction was implemented.

Sprint 8 had correctly made event_id deterministic and seed-aware, but generated order_id values still restarted from order-000001 for every deterministic seed.

Example of the old problem:

seed 42 -> order-000001

seed 99 -> order-000001

Those are different logical orders.

This was not a curated-deduplication bug because curated deduplication is keyed by event_id.

It would, however, become an analytics correctness bug because Sprint 9 reconstructs order lifecycles by grouping on order_id. If multiple generated datasets coexist in Bronze, unrelated orders must not be merged into one lifecycle.

Sprint 9 Order Identity Fix

Updated generated order identity so seed participates in order_id.

The generated shape is now like:

order-17-000001

order-42-000001

order-99-000001

This preserves the intended deterministic properties:

same seed + same logical order -> same order_id

different seeds -> different order_ids

Added a generator test proving order IDs from different seeds are disjoint.

Verification after this fix:

27 passed

Sprint 9 Concepts Learned

Querying Parquet Directly

DuckDB can query Parquet files directly without first importing them into a separate database server.

Mental model:

Parquet files
-> DuckDB
-> SQL

Parquet is where the analytical data lives.

DuckDB is the SQL query engine over those files.

Views provide reusable semantic layers over the underlying files.

Partition Discovery

Bronze is physically partitioned by event date using Hive-style directory names:

data/bronze/order_events/event_date=YYYY-MM-DD/*.parquet

DuckDB can discover event_date from that file / directory layout and expose the partition key as part of the analytical dataset.

Partition Pruning

When a query filters by event_date, DuckDB can avoid unrelated date partitions instead of treating the entire historical dataset as equally relevant.

Mental model:

partitioning = how data is organized physically on disk

partition pruning = avoiding partitions that cannot satisfy the filter

This project does not benchmark pruning performance in Sprint 9 because optimization / benchmarking is outside the sprint Definition of Done.

Curated Views

Business analytics should generally run over curated_order_events rather than duplicate-prone Bronze rows.

Raw-vs-unique analytics may intentionally read Bronze.

The separation remains:

Bronze = faithful stored event occurrences

Curated = one logical row per event_id

Order Lifecycle Reconstruction

Event-oriented rows were reconstructed into one analytical row per order_id.

Mental model:

Events answer:

what happened over time?

Order lifecycle answers:

what is the reconstructed story of this order?

Window Functions on Events

Used ROW_NUMBER() OVER (...) to assign a deterministic event position inside each order lifecycle without collapsing the individual event rows.

Key distinction learned:

GROUP BY collapses multiple rows into an aggregate result.

A window function computes information across related rows while preserving those rows.

Sprint 9 Version-Controlled SQL

Created:

sql/order_lifecycle.sql

Purpose:

Create order_lifecycle with one row per order_id.

It reconstructs:

created_at

paid_at

cancelled_at

shipped_at

It also keeps stage occurrence counts:

created_event_count

payment_event_count

cancelled_event_count

shipped_event_count

The counts are intentional data-quality signals.

For example, MIN(occurred_at) provides the first timestamp for a lifecycle stage, while created_event_count > 1 can still expose an abnormal repeated stage rather than silently hiding it.

Created:

sql/order_metrics.sql

Purpose:

Expose meaningful order-level analytics.

Metrics implemented include:

total_orders

paid_orders

cancelled_orders

shipped_orders

payment_completion_rate

cancellation_rate

avg_creation_to_payment_seconds

avg_creation_to_shipment_seconds

Created:

sql/order_event_sequence.sql

Purpose:

Assign event_position inside each order using ROW_NUMBER().

Ordering is deterministic using:

occurred_at

then ingested_at

then kafka_partition

then kafka_offset

Created:

sql/order_anomalies.sql

Purpose:

Expose lifecycle sequences that do not match the expected business model.

Implemented anomaly categories include:

first_event_is_not_order_created

shipment_without_prior_payment

shipment_after_cancellation

Anomalies are detected and surfaced; Sprint 9 does not automatically rewrite or delete suspicious source data.

The model remains:

Bronze = what arrived and was durably stored

Curated = logical-event deduplication

Anomaly query = what looks semantically suspicious

Created:

sql/demo_queries.sql

Purpose:

Document and demonstrate the analytical capabilities of Sprint 9.

The demo includes queries for:

raw records vs unique logical events

unique events by type

order lifecycle status counts

payment completion rate

cancellation rate

creation-to-payment latency

creation-to-shipment latency

lifecycle anomalies

partition-filtered analytics by event_date

The SQL demo is intentionally the Sprint 9 demonstration layer.

An interactive menu / CLI was discussed during Sprint 9, but no UI was added there because Sprint 9 was intentionally limited to analytical correctness. The updated Master Guide now includes a lightweight local analytics dashboard explicitly in Sprint 14. That future dashboard must reuse existing DuckDB views / version-controlled SQL rather than duplicate analytical business logic, and it must not turn the project into a frontend-heavy application.

Sprint 9 Analytics Tests

Created:

tests/test_analytics.py

Known-Answer Lifecycle Dataset

Used a deterministic dataset:

seed=17

event_count=10

Known lifecycle shape:

Order 1: created -> cancelled

Order 2: created -> paid -> shipped

Order 3: created -> paid -> shipped

Order 4: created -> cancelled

Verified order_lifecycle reconstructs exactly four orders with the expected timestamps and lifecycle-stage counts.

Verification after lifecycle reconstruction:

28 passed

Known-Answer Metrics

For the same deterministic dataset, verified:

total_orders = 4

paid_orders = 2

cancelled_orders = 2

shipped_orders = 2

payment_completion_rate = 0.5

cancellation_rate = 0.5

avg_creation_to_payment_seconds = 1.0

avg_creation_to_shipment_seconds = 2.0

This metrics coverage was added within the lifecycle test, so the test-function total did not increase at this step.

Anomaly Verification

Verified the valid deterministic dataset produces zero anomalies.

Added a separate known-answer invalid lifecycle:

order_created
-> order_shipped

with no prior payment_completed event.

Verified the anomaly view returns exactly:

shipment_without_prior_payment

Verification after the anomaly test:

29 passed

Mixed Parquet Files / Partitions Verification

Added analytics verification across two date partitions:

event_date=2026-01-01

event_date=2026-01-02

Verified DuckDB reads both partitions as one logical analytical dataset.

Verified the total curated row count across the two partitions.

Verified filtering with:

WHERE event_date = DATE '2026-01-02'

returns only the expected rows from the second date.

This satisfies the Master Guide requirement for mixed Parquet files / partitions without unnecessary benchmarking.

Verification after the mixed-partition test:

30 passed

Fresh Regenerated Data / Demo Verification

Added a final analytics test that starts from fresh tmp_path data rather than repository data from earlier manual runs.

The tested sequence is:

deterministic generator
-> fresh Parquet publication
-> Bronze view
-> Curated deduplicated view
-> order lifecycle
-> order metrics
-> event sequence
-> anomaly view
-> demo_queries.sql

Verified all demo queries execute successfully on regenerated data.

This proves the demo does not accidentally depend on stale pre-existing Parquet files.

Final verification:

PYTHONPATH=src python -m pytest -q

31 passed

Sprint 9 Meaningful Analytics Delivered

The sprint exceeds the minimum requirement of five meaningful analytics.

Available capabilities include:

raw event count

unique event count

duplicate count

events by type

total orders

paid orders

cancelled orders

shipped orders

payment completion rate

cancellation rate

creation-to-payment latency

creation-to-shipment latency

lifecycle anomaly detection

partition-filtered event analytics

Sprint 9 Definition of Done Status

COMPLETE and VERIFIED.

At least five meaningful analytics exist.

Satisfied.

The implementation exposes more than five real analytical capabilities.

No new database server is required.

Satisfied.

DuckDB queries the Parquet-backed data directly.

No PostgreSQL server, analytical warehouse server, BI service, or other new database infrastructure was introduced.

Queries are documented in the demo.

Satisfied.

sql/demo_queries.sql contains the main analytical demo queries.

Required verification from the Master Guide:

deterministic seed dataset

Satisfied with seed=17 known-answer analytics.

known-answer analytics tests

Satisfied for lifecycle reconstruction, metrics, and anomaly detection.

mixed Parquet files / partitions

Satisfied with two event_date partitions.

queries operate on fresh regenerated data

Satisfied with the final tmp_path analytical demo test.

Sprint 9 Scope Discipline

Did not add a dashboard.

Did not add a BI platform.

Did not add a new database server.

Did not build a complex dimensional warehouse.

Did not add Spark.

Did not add dbt.

Did not add Airflow.

Did not add S3 or cloud storage.

Did not add Iceberg or Delta Lake.

Did not add optimization / benchmarking work outside the Definition of Done.

Did not add an interactive CLI / UI solely for cosmetic polish.

Did not rebuild the Sprint 8 deduplication layer.

Did not claim exactly-once semantics.

Sprint 9 Repository Changes

Sprint 9 added / modified the following project files:

src/producer/generator.py

tests/test_producer_generator.py

tests/test_analytics.py

sql/order_lifecycle.sql

sql/order_metrics.sql

sql/order_event_sequence.sql

sql/order_anomalies.sql

sql/demo_queries.sql

The Sprint 8 curated layer remains in:

src/curated/dedup.py

No database-server configuration was added.

Current End-to-End Mental Model After Sprint 9

Producer generator
-> creates deterministic logical order events with seed-aware order identity

Producer
-> publishes events to Kafka and can intentionally duplicate a logical event for failure testing

Kafka
-> retained event transport with partition-local offsets and consumer-group progress

Consumer
-> validates records, sends poison data through the DLQ, batches valid records, and controls manual commit boundaries

MicroBatch
-> groups valid records in memory and tracks safe next offsets per Kafka partition

Parquet / Bronze
-> durably stores analytical event occurrences and may contain duplicates under at-least-once replay semantics

DuckDB / Curated
-> exposes one logical event per event_id

Order Lifecycle
-> reconstructs one analytical row per order_id

Order Metrics
-> exposes business counts, rates, and lifecycle latency

Event Sequence
-> preserves individual events while assigning their order inside each lifecycle

Anomaly View
-> surfaces semantically suspicious lifecycle sequences

Demo Queries
-> provide a small version-controlled analytical demonstration over the data product

The platform now proves both:

ingestion correctness

and

useful downstream analytics

Current Project Status

Sprint 0 — Scope Freeze, Decisions, and Bootstrap: COMPLETE and VERIFIED.

Sprint 1 — Kafka Fundamentals and Local Broker: COMPLETE and VERIFIED.

Sprint 2 — Versioned Event Contracts: COMPLETE and VERIFIED.

Sprint 3 — Realistic Deterministic Producer: COMPLETE and VERIFIED.

Sprint 4 — Partitions, Keys, and Consumer Groups: COMPLETE and VERIFIED.

Sprint 5 — Manual Offsets and At-Least-Once Semantics: COMPLETE and VERIFIED.

Sprint 6 — Validation Failures and DLQ: COMPLETE and VERIFIED.

Sprint 7 — Micro-Batched Parquet Sink: COMPLETE and VERIFIED.

Sprint 8 — Replay, Duplicate Delivery, and Deduplication: COMPLETE and VERIFIED.

Sprint 9 — DuckDB Analytics: COMPLETE and VERIFIED.

Sprint 10 — Schema Evolution: IMPLEMENTATION COMPLETE and TECHNICALLY VERIFIED.

Sprint 11 — Observability, Tests, CI, and Portability: NOT STARTED.

Sprint 12 — Replay and Backfill: NOT STARTED.

Sprint 13 — Data Quality: NOT STARTED.

Sprint 14 — Local Analytics Dashboard: NOT STARTED.

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation: NOT STARTED.

Sprint 10 has one intentionally deferred Master Guide Definition of Done item: full compatibility-behavior documentation. That documentation will be completed as part of Sprint 15 so the final project documentation explains the system cohesively rather than creating a temporary standalone documentation artifact now.

Roadmap extension decision:

The project was intentionally extended by three implementation sprints before the final documentation sprint.

New sequence after Sprint 11:

Sprint 12 — Replay and Backfill

Sprint 13 — Data Quality

Sprint 14 — Local Analytics Dashboard

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

The original final documentation/portfolio Sprint 12 was renumbered to Sprint 15.

Current step:

Begin Sprint 11 — Observability, Tests, CI, and Portability.

Do not relabel Sprint 10 as fully COMPLETE and VERIFIED until the deferred documentation requirement is satisfied in Sprint 15.

What Sprint 10 Completed

Objective

Demonstrate that the event contract is not frozen forever and that the platform can evolve one event contract without breaking supported historical data or forcing downstream analytics to branch on every event version.

Concepts Learned

backward compatibility

additive change

breaking change

version-aware validation

normalization across versions

stable downstream schema

when Schema Registry is and is not justified

Sprint 10 Schema Change

Implemented one small, justified v2 for order_created.

The v2 change adds the optional field:

sales_channel

This was chosen because it is a realistic additive business/analytics field and demonstrates schema evolution without inventing unnecessary versions or changing the meaning of existing fields.

The project did not create artificial v2 copies of every event type.

Current supported contract behavior:

order_created schema_version=1
-> supported
-> no sales_channel in the source payload
-> normalized downstream as sales_channel = NULL

order_created schema_version=2
-> supported
-> sales_channel is accepted and preserved

payment_completed
order_cancelled
order_shipped
-> remain on schema_version=1 because their contracts did not change

unsupported future schema versions
-> contract validation fails predictably
-> existing ValidationError handling sends the source record to the DLQ

Version-Aware Contract Implementation

Modified:

src/contracts/events.py

Introduced a shared envelope base for fields common across versions.

Version-specific envelopes keep schema_version strict:

EventEnvelope
-> schema_version: Literal[1]

EventEnvelopeV2
-> schema_version: Literal[2]

Added:

OrderCreatedPayloadV2

OrderCreatedEventV2

The v2 payload extends the existing order_created payload with optional sales_channel while preserving the existing field meanings.

Validation now uses two discriminators conceptually:

schema_version
-> selects the versioned event union

event_type
-> selects the concrete event type within that supported version

The resulting mental model is:

schema_version
-> which contract version should interpret the record?

event_type
-> which event model inside that version?

normalization
-> how should supported versions become one stable downstream representation?

The project intentionally did not use a single permissive model such as schema_version: Literal[1, 2] with many optional fields because that would weaken the distinction between explicit contract versions.

Contract Tests

Updated tests/test_event_contracts.py.

Verified:

v1 order_created still validates

v2 order_created validates

v2 sales_channel is preserved

unsupported future schema_version=3 is rejected

The focused contract test run passed.

Stable Downstream Normalization

Modified:

src/storage/parquet_sink.py

The existing normalize_event() pattern was reused rather than introducing a new abstraction.

Added sales_channel to the stable Parquet schema.

Normalization behavior:

order_created v1
-> sales_channel = NULL

order_created v2
-> sales_channel = event.payload.sales_channel

Both versions therefore produce one stable downstream row shape.

This keeps DuckDB analytics and other downstream code from needing repeated version checks.

Parquet Verification

Updated tests/test_parquet_sink.py.

Added a focused mixed-version normalization test.

Verified one v1 order_created and one v2 order_created normalize into the same PARQUET_SCHEMA.

Verified:

v1 sales_channel is NULL

v2 sales_channel is preserved

the value is actually written into and read back from Parquet

Import Identity Issue Found and Resolved

During the first Parquet test run, the v2 sales_channel remained NULL even though the v2 object contained the field.

Root cause:

The test imported the v2 model from:

src.contracts.events

while production code under PYTHONPATH=src imported it from:

contracts.events

Python treated those as different module/class identities, so isinstance(event, OrderCreatedEventV2) returned False.

The test imports were aligned with the project's runtime import convention:

from contracts.events import ...

After that correction, the focused tests passed.

Important lesson:

Under this repository's PYTHONPATH=src execution model, do not mix src.contracts.events and contracts.events class imports when class identity matters.

Historical Parquet Compatibility

A real Sprint 10 red flag was identified before implementation:

Historical Parquet files from earlier sprints do not contain sales_channel.

New Parquet files do contain sales_channel.

Deleting historical data would violate the Sprint 10 Definition of Done.

Modified:

src/curated/dedup.py

DuckDB now reads the Bronze Parquet glob using:

union_by_name = true

This allows historical and new Parquet files with additive schema differences to be read together by column name.

Behavior:

historical file without sales_channel
-> DuckDB exposes sales_channel as NULL

new file with sales_channel
-> DuckDB exposes the stored value

Historical files do not need to be deleted or rewritten.

Historical Compatibility Test

Updated tests/test_curated_dedup.py.

The test deliberately creates:

one historical Parquet file whose physical schema does not contain sales_channel at all

one new Parquet file whose schema contains sales_channel

Then it creates the real Bronze/Curated DuckDB views and queries both files together.

Verified:

historical row -> schema_version=1, sales_channel=NULL

new row -> schema_version=2, sales_channel=web

This directly proves the Master Guide requirement that historical Parquet files do not need to be deleted.

Producer Version Support

Modified:

src/producer/generator.py

src/producer/app.py

The deterministic generator now accepts:

order_created_version=1

or

order_created_version=2

Default remains version 1 so existing calls remain backward compatible.

For order_created v2, the deterministic generator supplies a sales_channel from the intentionally small set:

web

mobile_app

partner

The generator rejects unsupported requested order_created versions.

The real producer CLI now exposes:

--order-created-version 1

or

--order-created-version 2

No Kafka integration experiment was repeated merely to observe output because automated tests are sufficient for this behavior and the Master Guide explicitly discourages unnecessary repeated experiments.

Producer Tests

Updated tests/test_producer_generator.py.

Verified:

the generator can intentionally emit order_created v2

v2 generated events contain supported sales_channel values

unsupported requested order_created versions are rejected

existing producer behavior remains green

Consumer Version Behavior

No new schema-specific branching was added to src/consumer/app.py.

This is intentional.

The consumer already validates incoming JSON through the shared event_adapter.

After Sprint 10 contract changes:

v1 -> accepted by event_adapter

v2 -> accepted by event_adapter

unsupported future version -> ValidationError

The existing Sprint 6 ValidationError path already performs:

ValidationError
-> build DLQ record
-> publish to orders.events.dlq.v1
-> wait for confirmed DLQ delivery
-> commit the source Kafka message

Therefore Sprint 10 reuses existing failure semantics rather than duplicating version-specific DLQ logic.

Consumer Schema-Evolution Tests

Added:

tests/test_consumer_schema_evolution.py

The tests use lightweight fake Kafka Consumer/Producer objects while exercising the real consumer processing loop.

This avoids starting a real broker when deterministic tests can prove the required behavior.

Mixed v1/v2 Stream Verification

Generated one order_created v1 and one order_created v2.

Passed both through the real consumer processing path.

Verified:

both records are accepted

both reach the normalized batch

v1 sales_channel = NULL

v2 sales_channel is preserved

the batch commit advances beyond both source offsets

This satisfies the Master Guide mixed v1/v2 stream verification requirement.

Unsupported Future Version DLQ Verification

Created an otherwise valid order_created record and changed:

schema_version = 3

Verified:

the record is rejected by contract validation

the record does not reach Parquet publication

the record is published to orders.events.dlq.v1

the DLQ payload preserves the unsupported schema_version and source Kafka metadata

the source Kafka message is committed after confirmed DLQ delivery

This proves unsupported future versions reuse the existing poison-data/DLQ semantics correctly.

Sprint 10 Verification Strategy

Did not repeat Sprint 0–9 manual Kafka experiments.

Used focused automated tests when they fully proved the required behavior.

After focused Sprint 10 tests were green, the full project test suite was run and reported green.

The exact final test count was not captured in the conversation output, so this state intentionally does not invent a number.

Sprint 10 Technical Verification Summary

Verified:

v1 still works

v2 works

validation is version-aware

v2 field is preserved

v1 and v2 normalize to one stable sink schema

historical Parquet files remain valid without deletion

old and new Parquet schemas are readable together

Producer can emit order_created v1 or v2

mixed v1/v2 consumer processing works

unsupported future versions are rejected

unsupported future versions go to the existing DLQ

source offset commit occurs after confirmed DLQ delivery

full project test suite remains green

Schema Registry Decision

Schema Registry was intentionally not added.

Current project conditions:

one Python codebase

small controlled number of producers/consumers

versioned Pydantic contracts

automated compatibility tests

limited schema evolution

Under these conditions, a Schema Registry would add infrastructure and complexity without solving a current project problem.

A Schema Registry could become justified when the platform has conditions such as:

many independently deployed producers and consumers

multiple teams owning event contracts

multiple implementation languages

frequent schema evolution

need for centralized compatibility enforcement

need for centralized schema discovery/governance

Key lesson:

schema_version=2 does not automatically mean Schema Registry is required.

Sprint 10 Definition of Done Status

Historical Parquet files do not need to be deleted.

SATISFIED and VERIFIED.

The student can explain when a Schema Registry might become justified.

SATISFIED.

Compatibility behavior is documented.

DEFERRED BY DECISION TO SPRINT 15.

The learner chose to create the full project documentation cohesively in the final portfolio/documentation sprint rather than creating a standalone Sprint 10 compatibility document now.

Therefore the accurate current status is:

Sprint 10 — IMPLEMENTATION COMPLETE and TECHNICALLY VERIFIED.

It is not yet labeled fully COMPLETE and VERIFIED against every literal Master Guide DoD item because the compatibility-documentation item is intentionally deferred.

Sprint 10 Scope Discipline

Did not add Schema Registry.

Did not create artificial versions for unchanged event types.

Did not add exactly-once semantics.

Did not add Kafka transactions.

Did not add Redis deduplication.

Did not add S3.

Did not add Iceberg or Delta Lake.

Did not add Spark.

Did not add dbt.

Did not add Airflow.

Did not add Kubernetes.

Did not add cloud services.

Did not add optimization or benchmarking work.

Did not introduce speculative abstractions or unrelated refactors.

Sprint 10 Repository Changes

Sprint 10 added / modified the following project files:

src/contracts/events.py

src/storage/parquet_sink.py

src/curated/dedup.py

src/producer/generator.py

src/producer/app.py

tests/test_event_contracts.py

tests/test_parquet_sink.py

tests/test_curated_dedup.py

tests/test_producer_generator.py

tests/test_consumer_schema_evolution.py

No Schema Registry configuration or service was added.

No new database, cloud service, or paid dependency was added.

Current End-to-End Mental Model After Sprint 10

Producer Generator
-> creates deterministic logical order lifecycles
-> can intentionally emit order_created v1 or v2

Producer
-> publishes keyed order events to Kafka
-> retains existing duplicate/failure test capability

Kafka
-> retained event transport with partition-local ordering, offsets, replay, and consumer-group progress

Version-Aware Contracts
-> schema_version chooses the supported contract version
-> event_type chooses the concrete event inside that version
-> unsupported future versions fail predictably

Consumer
-> validates records through the shared version-aware event_adapter
-> sends poison/unsupported records through the existing confirmed-delivery DLQ path
-> batches valid records
-> controls manual offset commits

Normalization
-> converts supported event versions to one stable downstream row schema
-> v1 order_created receives sales_channel=NULL
-> v2 order_created preserves sales_channel

Parquet / Bronze
-> stores the stable analytical schema for new files
-> may contain duplicates because ingestion remains at-least-once
-> historical files are not rewritten merely because the schema evolved

DuckDB Bronze Reader
-> uses union_by_name=true
-> reads old files without sales_channel and new files with sales_channel together

DuckDB / Curated
-> deduplicates by event_id
-> keeps the deterministic first occurrence

Order Lifecycle / Metrics / Sequence / Anomalies
-> continue consuming the stable curated schema
-> do not need version-specific branching for the additive field

Delivery Semantics Remain

at-least-once ingestion
+
downstream deduplication

The project still does not claim exactly-once semantics.

Sprint 11 Objective

Sprint 11 — Observability, Tests, CI, and Portability

Expected time from PROJECT_MASTER_GUIDE.md:

4–6 hours

Objective:

Make the system diagnosable, verifiable, and reproducible from a clean clone.

Sprint 11 Concepts to Learn Before Implementation

practical observability

logs

counters

timings

unit vs integration testing in a broker/filesystem system

failure-semantics testing

Sprint 11 Planned Implementation Scope from PROJECT_MASTER_GUIDE.md

Structured logs with useful context where appropriate, including:

event_id

order_id

partition

offset

event type

failure category

Lightweight metrics / counters, with examples such as:

consumed records

valid records

invalid records

DLQ records

batches flushed

files written

rows written

processing failures

Testing areas to inspect and fill only where meaningful:

contract unit tests

generator tests

storage helper tests

Kafka integration tests

DLQ integration tests

Parquet integration tests

DuckDB analytics tests

failure/replay tests

CI is optional and should be included only if it remains stable, zero cost, and worth the setup time.

Portability requires a clean-clone setup test.

Sprint 11 Testing / Verification

happy path

crash/replay path

bad data

sink failure

data directory is gitignored

no secrets

no paid credentials

Sprint 11 Definition of Done Target

System can be recreated from a clean clone.

Test suite proves meaningful behavior.

Logs make failures understandable.

CI, if included, uses no paid infrastructure.

Sprint 11 Do NOT Build Yet

Prometheus/Grafana stack

distributed tracing stack

heavy load-testing platform

Sprint 11 Red Flag Checkpoint

If observability requires several new containers, ask:

What failure can we currently not understand without them?

If there is no strong answer, do not add them.

Roadmap After Sprint 11

The Master Guide was extended on 2026-08-27 with three additional implementation sprints before the final portfolio/documentation sprint.

The authoritative future sequence is:

Sprint 12 — Replay and Backfill

Sprint 13 — Data Quality

Sprint 14 — Local Analytics Dashboard

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

The original final Sprint 12 was moved to Sprint 15.

Sprint 12 — Replay and Backfill

Status:

NOT STARTED.

Expected time:

3–5 hours.

Objective:

Demonstrate that downstream analytical state can be rebuilt from already-captured Bronze Parquet data without regenerating source events and without requiring Kafka replay by default.

Concepts to learn:

replay vs backfill vs reprocessing

Bronze as a durable source of truth for downstream rebuilds

idempotent rebuilds

bounded / selective backfills

separation between ingestion and downstream processing

deterministic reprocessing

Planned implementation scope:

Create one small offline replay/backfill path that starts from existing Bronze Parquet.

Reuse the existing curated / SQL logic rather than creating a competing transformation implementation.

Support a full downstream rebuild.

A bounded rebuild by event_date or another existing natural partition boundary may be added only if it remains simple and useful.

Choose the smallest derived output that teaches safe reprocessing without creating an unnecessary new storage layer.

Important invariants:

Bronze input remains immutable.

No source-event regeneration is required.

Repeated runs must not silently accumulate duplicate derived results.

A failed backfill must not corrupt trusted Bronze data.

Verification target:

run with Kafka stopped / unused

repeated run produces the same logical result

Bronze files remain unchanged

known-answer lifecycle / analytics results match the source data

bounded scope is verified if bounded backfill is implemented

Sprint 12 Definition of Done target:

The student can explain Kafka replay vs offline replay vs backfill vs reprocessing.

Downstream state can be rebuilt from Bronze without regenerating source events.

Repeated execution is deterministic and does not accumulate accidental duplicates.

Existing transformation logic is reused instead of forked.

No Kafka broker is required for the offline backfill path itself.

Do not add:

Airflow

Spark

distributed backfill orchestration

new object storage

a second transformation framework

Sprint 13 — Data Quality

Status:

NOT STARTED.

Expected time:

3–5 hours.

Objective:

Add explicit dataset-level quality checks beyond per-event Pydantic contract validation.

Concepts to learn:

contract validation vs dataset-level data quality

row-level vs dataset-level checks

business invariants

layer-specific expectations

quality thresholds

PASS / WARN / FAIL style reporting where useful

Planned implementation scope:

Build a small Data Quality runner using the existing Python + DuckDB stack.

Do not introduce a heavy data-quality framework by default.

Meaningful checks may include:

required identity / Kafka metadata fields are not NULL

supported persisted schema versions

event_date consistency with occurred_at where appropriate

Bronze duplicate count / duplicate rate measurement

Curated event_id uniqueness

lifecycle anomaly counts

order lifecycle consistency

business values that should remain valid after storage

The quality system must distinguish layer expectations. Bronze duplicates are allowed and measurable; duplicate logical events should not survive into Curated.

Produce a concise structured result/report with:

check name

status

observed count/value

expected rule or threshold

useful failure detail

Verification target:

clean deterministic dataset passes the expected checks

deliberately bad deterministic dataset triggers the intended named checks

tests identify the specific violated rule

Bronze-vs-Curated duplicate expectations are verified correctly

report is understandable without reading implementation code

Sprint 13 Definition of Done target:

The student can explain why a Pydantic-valid event can still contribute to a bad dataset.

Checks exist at the appropriate dataset/layer level.

Clean and deliberately bad datasets produce predictable results.

Failures identify which rule was violated and why.

The implementation remains zero-cost and uses the existing data stack.

Do not add by default:

Great Expectations

Soda or hosted quality services

ML anomaly detection

production alerting platform

arbitrary dozens of checks

Sprint 14 — Local Analytics Dashboard

Status:

NOT STARTED.

Expected time:

4–6 hours.

Objective:

Expose the existing analytical data product through a simple local interface so the project can be explored without manually writing or running SQL for every question.

Concepts to learn:

analytical serving layer

separation between query/business logic and presentation

local application state and filters

turning engineering outputs into a usable data product

Planned implementation scope:

Build one lightweight local dashboard.

A simple Python-local tool such as Streamlit may be used if compatibility is verified when Sprint 14 begins.

The dashboard must read from existing DuckDB views / version-controlled SQL and must not recreate analytical formulas in UI code.

Minimum useful capabilities:

headline order / lifecycle metrics

payment and cancellation rates

duplicate metrics

anomaly visibility

schema-version visibility

data-quality summary from Sprint 13

date / event_date filtering where useful

Tables and a small number of useful charts are acceptable, but correctness and clarity take priority over visual polish.

No live push/WebSocket requirement exists. Fresh data may appear on normal refresh/rerun.

Verification target:

query/data-loading helpers tested against deterministic known-answer data

existing SQL / DuckDB remains the source of metric definitions

fresh regenerated local data is reflected correctly

dashboard launches from a documented local command

no cloud account, paid service, or secret is required

a simple manual UI smoke check is sufficient unless a real rendering bug requires more

Sprint 14 Definition of Done target:

A user can inspect the main analytical results without writing SQL.

The UI does not duplicate core analytics/business logic.

The dashboard works locally from documented setup.

It exposes meaningful existing results rather than decorative charts.

The student can explain where the data comes from and which layer owns each calculation.

Do not add:

cloud deployment

user authentication

production web backend

BI platform

custom frontend framework

real-time push infrastructure

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

Status:

NOT STARTED.

Expected time:

4–6 hours.

Objective:

Turn the complete working system into a portfolio artifact that a recruiter/interviewer can understand quickly and that the student can explain deeply.

Planned implementation scope:

Create the final README covering:

problem

project goals

architecture

quickstart

core concepts

failure semantics

schema evolution / compatibility behavior

replay / backfill behavior

data-quality approach

local dashboard usage

design decisions

tradeoffs

limitations

what would change in production

Create final diagrams, at minimum:

architecture diagram

event/data flow

failure/replay flow if useful

offline replay/backfill flow if useful

Complete documentation for:

demo guide

failure semantics

schema evolution / compatibility documentation deferred from Sprint 10

replay/backfill behavior

data-quality rules / interpretation

known limitations

interview question bank

The student's final interview answers should be written in the student's own words.

Final demo should be able to show:

producer running

multiple Kafka partitions

two consumer instances in one group

poison event -> DLQ

crash/replay

duplicate raw data

deduplicated curated result

mixed schema versions

DuckDB analytics

offline replay/backfill from Bronze

data-quality report

local analytics dashboard

Sprint 15 Definition of Done target:

Interviewer can understand within minutes why Project 4 differs from Project 3.

Every important README claim has code/test/demo evidence.

Sprint 10 compatibility behavior is fully documented.

Replay/backfill and data-quality behavior are documented accurately.

No documentation drift remains.

Student can explain failure semantics without reading code.

Student can explain schema evolution, offline backfill, and dataset-level data quality in their own words.

Clean-clone demo works.

Dashboard launches locally from documented setup.

After Sprint 15 compatibility documentation is complete, Sprint 10 may be relabeled fully COMPLETE and VERIFIED if no other Sprint 10 DoD item is missing.

Do not add just before release:

Spark

Airflow

Kubernetes

extra technology logos

cosmetic feature creep

Intentionally Not Building Yet

Do not begin these unless the Master Guide requires them or repository evidence reveals a genuine problem:

Prometheus/Grafana stack

distributed tracing stack

heavy load-testing platform

Schema Registry by default

exactly-once Kafka transactions

Redis deduplication

S3

Iceberg

Delta Lake

Kubernetes

cloud services

Spark

dbt

Airflow

optimization / benchmarking outside the Master Guide

Learning Workflow Reminder

For genuinely new Python concepts or APIs, use this order:

explain the concept and why the project needs it
-> explain the mental model and important behavior
-> provide the complete code for that implementation step in one piece
-> explain how the code works
-> learner implements / adapts the meaningful core logic
-> run only the verification required by the Definition of Done

Do not construct a new function incrementally across several messages before the learner understands the whole concept.

Do not create disposable experiments or repetitive typing exercises when the concept can be learned safely through the real project code.

For repetitive implementation after the concept is understood, provide the mechanical code directly rather than turning it into low-value busywork.

For incidental non-Python syntax such as YAML, Docker Compose, infrastructure configuration, or shell plumbing, provide ready-to-paste code/configuration and explain only the relevant parts.

Use only the minimum real terminal experiments required to prove the current sprint Definition of Done.

Do not expand a successful proof into a large repetitive experiment matrix.

First Step for the Next Conversation

Read PROJECT_MASTER_GUIDE.md completely.

Read LEARNING_PROFILE.md completely.

Read this PROJECT_STATE.md completely.

Read DAILY_REPORT.md completely.

Inspect the actual updated repository and files rather than relying on this state document alone.

Confirm Sprint 0 through Sprint 9 are COMPLETE and VERIFIED.

Confirm Sprint 10 is IMPLEMENTATION COMPLETE and TECHNICALLY VERIFIED, with only the compatibility-documentation DoD item intentionally deferred to Sprint 15.

Do not repeat Sprint 0–10 verification unless repository inspection reveals a real regression, missing implementation, or an unproven Definition of Done item.

Begin Sprint 11 — Observability, Tests, CI, and Portability.

Before implementation, reread the exact Sprint 11 scope and Definition of Done from PROJECT_MASTER_GUIDE.md.

Inspect the current consumer logging, producer logging, batch flush reporting, DLQ error context, tests, .gitignore, pyproject.toml, Docker setup, and clean-clone requirements before choosing changes.

Teach the Sprint 11 observability/testing concepts before adding new logging or counters.

Prefer lightweight in-process logs/counters and meaningful tests.

Do not introduce Prometheus, Grafana, distributed tracing, or additional observability containers unless a real failure cannot be understood without them.

Treat CI as optional: use it only if it remains stable, zero cost, and worth the setup time.

Preserve the updated roadmap:

Sprint 11 — Observability, Tests, CI, and Portability

Sprint 12 — Replay and Backfill

Sprint 13 — Data Quality

Sprint 14 — Local Analytics Dashboard

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

Preserve Sprint 10 decisions:

version-aware Pydantic contracts

order_created v1 + v2 only where justified

stable downstream normalization

historical Parquet compatibility through DuckDB union_by_name

unsupported future versions through the existing DLQ path

no Schema Registry by default

Do not jump ahead past Sprint 11. After Sprint 11, follow the updated Master Guide sequence: Sprint 12 Replay and Backfill -> Sprint 13 Data Quality -> Sprint 14 Local Analytics Dashboard -> Sprint 15 Portfolio Finish, Demo, and Interview Preparation. Sprint 15 must absorb the deferred Sprint 10 compatibility documentation.