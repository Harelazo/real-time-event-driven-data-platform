DAILY REPORT

2026-08-21 — Sprint 0

Session Goal

Start Project 4 from the actual repository and complete Sprint 0 only.

Completed

Inspected the uploaded repository ZIP and read PROJECT_MASTER_GUIDE.md and LEARNING_PROFILE.md.

Confirmed implementation had not started before this session.

Verified the local machine and Python environment.

Created and activated .venv.

Chose and verified the initial dependency versions.

Created pyproject.toml with runtime and dev dependencies.

Installed dependencies successfully.

Verified pip check, imports, pytest, Docker Engine, package versions, and compileall.

Learned and clarified why the project uses Kafka, Pydantic, Parquet, and DuckDB, and why Spark/Airflow are intentionally excluded for now.

Froze the initial Kafka topic/group names.

Updated the Master Guide so Sprint 0 no longer requires an early README or separate ADR decision files. The README is deferred to Sprint 12.

Cleaned generated *.egg-info metadata and ignored it in Git.

Sprint Result

Sprint 0 is COMPLETE and VERIFIED.

Next Session

Begin Sprint 1 — Kafka Fundamentals and Local Broker.

Start with concepts before implementation: broker, record, topic, partition, key, offset, retention, replay, and basic consumer-group semantics. Then create the smallest local Kafka setup required by Sprint 1.

Do not jump ahead to the real producer, contracts, Parquet, DuckDB, or later-sprint work.

2026-08-21 — Sprint 1

Session Goal

Learn Kafka fundamentals first, then build and verify the smallest local Kafka environment required for Sprint 1.

Completed

Learned and clarified the core Kafka concepts before implementation:

broker

record

topic

partition

key

offset

retention

replay

consumer

consumer group

committed offset

auto.offset.reset

basic KRaft/controller responsibilities

Created a minimal Docker Compose setup using the official Apache Kafka 4.3.1 image and exposed the local broker on localhost:9092.

Started the broker successfully and verified it was running.

Created the main topic:

orders.events.v1

1 partition

replication factor 1

Inspected topic metadata and connected the observed values to the concepts of partition, leader, replicas, and ISR.

Produced records through the Kafka CLI and consumed them from the beginning.

Verified that consumption does not delete records and demonstrated replay from retained Kafka data.

Inspected partition offsets directly and confirmed that records with identical values are still distinct records when they occupy different offsets.

Created and used the consumer group:

orders-storage-consumer

Verified committed-offset behavior and lag:

CURRENT-OFFSET advanced independently for the consumer group

LOG-END-OFFSET represented the end position of the partition

LAG reached 0 after all available records were consumed

Added a new record after the group had already consumed the existing log and verified that the same group resumed from its committed position rather than rereading the full history.

Created and ran a minimal Python producer experiment using confluent-kafka.

Verified that the Python producer successfully wrote keyed records to Kafka and inspected their keys, partitions, and offsets from Kafka.

Created and ran a minimal Python consumer experiment using confluent-kafka.

Learned and used the basic Python consumer flow:

configuration

subscribe

poll loop

message key/value decoding

partition and offset inspection

close

Verified an end-to-end flow:

Python Producer -> Kafka -> Python Consumer

Restarted the Kafka broker and verified that the topic and previously written records remained available after the restart.

Learning Workflow Adjustments

For non-Python infrastructure/configuration syntax such as Docker Compose, YAML, configuration files, and shell plumbing, provide complete ready-to-paste code and explain what each important part does and why it is required. The learner is not expected to reconstruct or memorize incidental non-Python syntax.

When introducing a new Python library or API, use a worked-example-first approach: provide a complete minimal runnable example, explain how the pieces connect, run and verify it, and only then move to learner-written variations or core implementation.

Avoid artificial verification exercises that merely repeat behavior already demonstrated unless they are required by the sprint Definition of Done or introduce a genuinely new concept.

Sprint Result

Sprint 1 is COMPLETE and VERIFIED.

The Sprint 1 Definition of Done was satisfied in practice:

Kafka fundamentals were understood before implementation.

A local Kafka broker was running successfully.

orders.events.v1 was created with the intended initial single-partition setup.

More than 10 records were produced/consumed during the experiments.

Topic metadata and offsets were inspected.

Consumer-group and committed-offset behavior were demonstrated.

Tiny Python producer and consumer experiments worked end to end.

Broker restart persistence was verified.

Next Session

Begin Sprint 2 — Versioned Event Contracts.

Sprint 2 has NOT started yet.

Start with concepts before implementation:

data contracts

envelope vs payload

event time vs ingestion time

schema versioning

Pydantic fundamentals

Then build the event contracts incrementally according to PROJECT_MASTER_GUIDE.md and LEARNING_PROFILE.md.

Do not assume that any Pydantic experiment or Sprint 2 implementation shown conversationally was created or executed. No Sprint 2 code has been implemented yet.

2026-08-21 — Sprint 2

Session Goal

Learn the event-contract concepts required by the project and implement/verify the complete Sprint 2 contract layer without building later-sprint components.

Completed

Inspected the actual repository state before starting and confirmed Sprint 0 and Sprint 1 were COMPLETE and VERIFIED while Sprint 2 had not started.

Learned and clarified:

data contract

envelope vs payload

schema version

event time vs ingestion time

Pydantic BaseModel validation

strict validation

field constraints

nested models

Literal-based contract restrictions

discriminated unions

TypeAdapter validation

structured ValidationError output

Skipped a disposable pydantic_experiment.py after determining that a separate experiment would add little learning value. Pydantic was learned directly while building the real contract layer.

Created src/contracts/events.py.

Implemented a common EventEnvelope containing event_id, event_type, schema_version, occurred_at, and order_id.

Restricted event_type to the four core events and schema_version to version 1.

Used strict=True and extra="forbid" so invalid types and unexpected fields do not silently pass through the contract.

Implemented OrderCreatedPayload with required customer_id, positive Decimal amount, required currency, and positive integer item_count.

Chose Decimal for amount instead of float to avoid binary floating-point precision issues for monetary values.

Implemented the remaining payload models:

PaymentCompletedPayload

OrderCancelledPayload

OrderShippedPayload

Implemented the four concrete event models:

OrderCreatedEvent

PaymentCompletedEvent

OrderCancelledEvent

OrderShippedEvent

Each concrete event narrows event_type to its own Literal and validates the appropriate nested payload.

Implemented an event discriminated union using event_type and created a TypeAdapter so generic incoming JSON can be validated and routed automatically to the correct concrete event model.

Created tests/test_event_contracts.py.

Verified the happy path for order_created and confirmed that the discriminated union returns OrderCreatedEvent with a validated nested payload.

Verified JSON → model → JSON → model round-trip behavior.

Verified predictable rejection of:

missing required fields

wrong types

non-positive amount

unsupported event types

unsupported schema versions

unexpected extra payload fields

Verified valid parsing for payment_completed, order_cancelled, and order_shipped.

Verified structured Pydantic ValidationError information for invalid contracts.

Verification

Ran:

python -m pytest tests/test_event_contracts.py -v

All 11 Sprint 2 tests passed.

A direct pytest invocation initially produced ModuleNotFoundError for src; using python -m pytest from the project root resolved the invocation-path issue without changing the project code.

Learning Workflow Adjustments

Do not require repetitive manual implementation after a pattern is already understood; provide low-value mechanical repetition directly and preserve learner effort for concepts and core logic.

Do not create disposable experiments merely because a new library is involved when a minimal real-project implementation can teach the same API safely and more efficiently.

Sprint Result

Sprint 2 is COMPLETE and VERIFIED.

The Sprint 2 Definition of Done was satisfied in practice:

all four core event types have explicit contracts

all four have meaningful validation coverage

invalid data fails predictably

validation errors are structured and understandable

required JSON/model round-trip behavior works

unsupported event types and schema versions are rejected

no speculative fields were added

Next Session

Begin Sprint 3 — Realistic Deterministic Producer.

Sprint 3 has NOT started yet.

Before implementation, inspect the actual updated repository and read PROJECT_MASTER_GUIDE.md, LEARNING_PROFILE.md, PROJECT_STATE.md, and DAILY_REPORT.md.

Start with the Sprint 3 concepts:

producer acknowledgements at a practical level

delivery callback/error handling

Kafka keys

deterministic simulation

reproducibility with random seeds

Then build the deterministic event generator and producer incrementally.

Do not jump ahead to reliable consumer processing, DLQ, Parquet, DuckDB, or later-sprint work.

2026-08-22 — Sprint 3

Session Goal

Learn the new producer-behavior concepts required by Sprint 3, then build and verify a realistic deterministic Kafka producer incrementally without moving into consumer reliability or later-sprint storage/analytics work.

Completed

Inspected the uploaded repository ZIP and confirmed Sprint 0, Sprint 1, and Sprint 2 were COMPLETE and VERIFIED while Sprint 3 had not started in the uploaded repository.

Noted one documentation drift issue: LEARNING_PROFILE.md still contained an older current-status line saying Sprint 2 had not started, while PROJECT_STATE.md, DAILY_REPORT.md, the implemented contract code, and tests all showed Sprint 2 was complete. This did not justify repeating Sprint 2 verification.

Learned and clarified the Sprint 3 producer concepts before implementation:

producer acknowledgements and the practical meaning of acks

delivery callbacks and asynchronous delivery results

immediate/local producer failures vs final delivery failures

Kafka record keys and why order_id is the correct key for per-order partition affinity

Kafka ordering scope: ordering is guaranteed within a partition, not globally across a topic

deterministic simulation

reproducibility with random seeds

why generation rate must be separated from logical event generation

Built src/producer/generator.py.

Implemented deterministic generation using a dedicated random.Random(seed) instance rather than global random state.

Implemented deterministic order IDs, customer IDs, event IDs, transaction IDs, tracking IDs, and event timestamps so repeated runs are reproducible.

Used a fixed base event time and deterministic increments rather than datetime.now().

Made event_count represent the exact requested number of events rather than the number of orders.

Implemented coherent generated order lifecycles with the following valid paths:

order_created -> order_cancelled

order_created -> payment_completed

order_created -> payment_completed -> order_shipped

Allowed the generated stream to end with an incomplete but valid in-progress lifecycle when event_count stops the simulation between lifecycle stages.

Added deterministic realistic variation for:

item_count

amount

payment_method

cancellation reason

carrier

Generated monetary values through integer cents and Decimal rather than generating money through binary floating-point values.

Added input validation so negative event_count values raise ValueError while event_count=0 remains a valid empty stream.

Created tests/test_producer_generator.py.

Added generator tests covering:

same seed produces the same event sequence

different seeds change the generated sequence

returned event count exactly matches the requested event_count

generated order lifecycles remain coherent

negative event_count is rejected

Built src/producer/app.py as the real Sprint 3 Kafka producer entry point.

Connected the deterministic generator directly to the existing Sprint 2 Pydantic event models.

Serialized events using model_dump_json().

Used event.order_id as the Kafka record key for every produced event.

Configured the producer with:

bootstrap.servers=localhost:9092

acks=all

Added a delivery callback that records delivery failures instead of allowing them to be silently ignored.

Added producer.poll(0) during production so completed delivery callbacks can be serviced while the producer is running.

Used producer.flush() at shutdown and checked for remaining messages.

Made final delivery failures fail the run with RuntimeError rather than allowing a false-success process exit.

Refactored the producer into run_producer(event_count, seed, generation_rate) so one producer run is reusable and configurable rather than hard-coded as top-level script logic.

Added the standard Python main entry-point guard so importing the module does not automatically start a producer run.

Added configurable generation rate:

positive value -> approximate events per second

0 -> send as fast as possible

negative value -> rejected with ValueError

Kept generation rate outside the deterministic generator so changing send speed does not change the logical generated event sequence.

Added argparse command-line configuration for:

--event-count

--seed

--generation-rate

Added graceful KeyboardInterrupt handling:

Ctrl+C stops further production

pending producer work is flushed in finally

producer can be restarted immediately afterward

Added successful-delivery counting through the delivery callback so normal and interrupted runs report actual acknowledged deliveries rather than merely the number of events originally requested.

Verification

Verified deterministic generation manually:

generate_events(event_count=20, seed=42) == generate_events(event_count=20, seed=42) -> True

generate_events(event_count=20, seed=42) == generate_events(event_count=20, seed=99) -> False

len(generate_events(event_count=20, seed=42)) -> 20

Inspected a generated stream and confirmed coherent per-order event sequences such as:

order_created -> payment_completed -> order_shipped

order_created -> order_cancelled

Ran:

python -m pytest -v tests/test_producer_generator.py

All 5 Sprint 3 generator tests passed.

Verified successful Kafka delivery with delivery callbacks and observed records acknowledged on orders.events.v1 with partition and offset information.

Performed an intentional producer failure test by temporarily pointing bootstrap.servers to localhost:9999 and setting a short message timeout.

Observed connection failures and five final delivery callback failures.

Confirmed the application surfaced the failure and terminated with:

RuntimeError: 5 messages failed delivery

Restored the real broker configuration afterward:

localhost:9092

acks=all

Verified invalid generation rate from the CLI:

python -m src.producer.app --event-count 5 --seed 42 --generation-rate -1

The run failed predictably with:

ValueError: generation_rate must be non-negative

Verified graceful stop and restart by running a throttled producer, interrupting it with Ctrl+C, allowing final flush behavior to complete, and then immediately running the producer again successfully.

Performed the final Sprint 3 production verification on the current implementation:

python -m src.producer.app --event-count 1000 --seed 42 --generation-rate 0

Result:

Successfully delivered 1000 events

No silent delivery errors or RuntimeError occurred during the successful 1,000-event run.

No external API was introduced.

No reliable-consumer processing, manual offset strategy, DLQ, Parquet sink, DuckDB analytics, or other later-sprint components were added.

Learning Workflow Adjustments

When a refactor is motivated by behavior that has not yet been made concrete, first demonstrate the concrete problem before introducing the abstraction. The event_count/order_count distinction became clearer after a real multi-event lifecycle existed.

Keep implementation steps narrow when moving from a learned concept into a new API surface. In particular, first connect one generated event to Kafka, then generalize to the event loop, then add delivery callbacks/error handling, rather than introducing the complete producer structure at once.

Continue preserving learner-written core Python logic while providing low-value CLI/configuration plumbing directly once the underlying behavior is understood.

Sprint Result

Sprint 3 is COMPLETE and VERIFIED.

The Sprint 3 Definition of Done was satisfied in practice:

the same seed reproduces the same logical event sequence

different seeds produce different deterministic sequences

generated lifecycles are coherent enough for later ordering, replay, failure, and analytics work

order_id is used as the Kafka record key

event count, generation rate, and seed are configurable

approximately 1,000 events were produced successfully with no silent delivery errors

producer delivery errors are surfaced clearly and cause a failed run

the producer supports graceful Ctrl+C interruption and can be restarted immediately

there is no external API dependency

Next Session

Begin Sprint 4 — Partitions, Keys, and Consumer Groups.

Before implementation, inspect the actual updated repository and read PROJECT_MASTER_GUIDE.md, LEARNING_PROFILE.md, PROJECT_STATE.md, and DAILY_REPORT.md.

Start with the Sprint 4 concepts before implementation:

ordering within a partition

partition-key distribution

consumer groups

partition assignment

rebalancing

relationship between partition count and consumer parallelism

Then change the main topic to three partitions and build only the basic observational consumer required by Sprint 4.

The Sprint 4 consumer should log topic, partition, offset, key, and event identity, then be used to demonstrate one-consumer and two-consumer same-group behavior, key-to-partition consistency, distribution across partitions, and reassignment after stopping one consumer.

Do not build the final offset commit strategy, DLQ, Parquet, DuckDB, or later-sprint components yet.
2026-08-24 — Sprint 4

Session Goal

Start Sprint 4 from the actual uploaded repository, learn Kafka partitioning and consumer-group behavior through the real project code, and avoid reopening Sprint 0–3 or drifting into later-sprint reliability/storage work.

Completed

Inspected the uploaded repository ZIP before implementation and read PROJECT_MASTER_GUIDE.md, LEARNING_PROFILE.md, PROJECT_STATE.md, and DAILY_REPORT.md.

Confirmed Sprint 0, Sprint 1, Sprint 2, and Sprint 3 were COMPLETE and VERIFIED according to the repository state and documentation.

Confirmed Sprint 4 had not started in the uploaded repository.

Noted an existing repository-layout detail: PROJECT_MASTER_GUIDE.md is at the repository root while LEARNING_PROFILE.md, PROJECT_STATE.md, and DAILY_REPORT.md are stored under bull.md/. No structural cleanup was performed because it is outside Sprint 4 scope.

Learned and clarified the Sprint 4 concepts needed before implementation:

ordering is guaranteed within a partition, not globally across a multi-partition topic

partitions are independent ordered logs with independent offsets

Kafka record keys provide partition affinity

using order_id as the record key keeps one order lifecycle on one partition under a stable partitioning setup

consumer groups divide partition ownership among group members

client.id identifies a consumer instance while group.id determines which consumers share the work

partition count limits active consumer parallelism inside one consumer group

rebalancing redistributes partition ownership when consumer-group membership changes

Changed the main Kafka topic orders.events.v1 from 1 partition to 3 partitions.

Verified the topic metadata showed:

PartitionCount: 3

ReplicationFactor: 1

partitions 0, 1, and 2 active on the local broker

Observed the existing-topic behavior after the partition-count increase:

Partition 0 retained its historical offsets from the original single-partition topic

new Partitions 1 and 2 started from offset 0

Kafka did not redistribute historical records when the partition count increased

Produced a deterministic 20-event stream and observed key-to-partition behavior directly.

Verified that repeated events for the same order_id remained on the same partition, including examples such as:

order-000001 -> Partition 2

order-000002 -> Partition 0

order-000005 -> Partition 1

Verified that lifecycle order was visible through increasing offsets within each partition.

Observed a valid partial lifecycle when the exact 20-event limit stopped generation mid-order, consistent with the Sprint 3 generator design.

Built src/consumer/app.py as the basic Sprint 4 observational consumer.

Implemented the real confluent-kafka Consumer API using:

Consumer configuration

subscribe()

poll()

message topic/partition/offset/key/value inspection

consumer close in finally

Added rebalance callbacks:

on_assign

on_revoke

The callbacks print partition ownership directly from the project application so consumer-group behavior can be learned through the real Python code instead of repeated Kafka CLI inspection.

The consumer logs the Sprint 4 identity fields:

topic

partition

offset

key

event_id

event_type

order_id

Added client-id visibility to record output so it is clear which consumer instance processed each record.

Made client.id configurable from the CLI using:

--client-id

Made group.id configurable from the CLI using:

--group-id

Clarified the distinction:

client.id -> identifies the specific consumer process

group.id -> determines which consumer processes cooperate and divide partitions

The first consumer run exposed a real historical-data issue rather than a Kafka-group problem.

The consumer successfully received all three partitions, then json.loads() failed on old non-JSON records written during Sprint 1 CLI experiments.

Observed behavior:

Consumer started successfully

Assigned partitions: orders.events.v1[0], orders.events.v1[1], orders.events.v1[2]

JSONDecodeError occurred while reading legacy plain-text records

consumer.close() ran through finally

on_revoke fired as the consumer left the group

Avoided adding premature malformed-message handling, retries, DLQ behavior, or reliable-processing logic because those belong to later sprints.

Changed the Sprint 4 observational consumer to use a new configurable group and auto.offset.reset=latest so a new Sprint 4 group begins from new records rather than replaying incompatible Sprint 1 experimental history.

Verified one-consumer assignment through the project code:

consumer-a -> Partitions 0, 1, and 2

Started a second instance with a different client.id but the same group.id.

Observed a real consumer-group rebalance through the Python callbacks.

Before consumer-b joined:

consumer-a -> P0, P1, P2

After consumer-b joined:

consumer-a revoked P0, P1, P2

consumer-a was reassigned P0, P1

consumer-b was assigned P2

This demonstrated that two consumers in the same group divide partition ownership rather than both processing every partition.

Connected the full Sprint 4 model:

order_id key -> partition selection

partition -> ordering boundary

consumer group -> partition ownership distribution

consumer instance -> processing of the partitions currently assigned to it

Clarified what happens when consumers outnumber partitions: with 3 partitions, at most 3 consumers in the same group can own active partitions at one time; additional consumers remain idle until ownership becomes available.

A later producer invocation exposed an existing import-path inconsistency in Sprint 3 when using:

python -m src.producer.app

The current producer code imports producer.generator and contracts.events as packages rooted at src, so the compatible invocation for the existing repository layout is:

PYTHONPATH=src python -m producer.app

No Sprint 3 refactor was performed because the producer logic itself was already COMPLETE and VERIFIED and changing package structure was outside the Sprint 4 learning objective.

Verified new produced records were consumed according to current partition ownership after the two-consumer assignment was established.

Learning Workflow Adjustments

Stopped using repeated Kafka CLI experiments as the primary teaching method after they became mechanical copy/paste rather than useful learning.

For the remainder of Sprint 4, new concepts were taught first in a compact mental model and then observed through the real src/consumer/app.py implementation.

Prefer project-code observability over disposable terminal experiments when both demonstrate the same concept.

Do not repeat verification merely to prove a mechanism already made clear unless the exact Sprint Definition of Done requires a distinct behavior.

Verification Status

Verified directly:

main topic has 3 partitions

key -> partition consistency for repeated order_id values

distribution of different order IDs across multiple partitions

ordering through increasing offsets within a partition

one consumer receives all 3 partitions when it is the only group member

two consumers in the same group divide the 3 partitions

joining a second consumer triggers rebalance and reassignment

consumer callbacks expose assignment and revocation from the real Python application

relationship between partition count and maximum active consumer parallelism is understood

The student can explain:

why two consumers in the same group do not both process every partition

what happens when there are more consumers than partitions

the exact scope of Kafka ordering

why order_id as the key preserves per-order ordering while allowing parallelism across different orders

One explicit PROJECT_MASTER_GUIDE verification action was NOT executed directly in this session:

stop one consumer and observe the remaining consumer receive the released partition(s)

The opposite membership-change direction was demonstrated when consumer-b joined and caused a real rebalance, so the rebalance mechanism itself was observed. However, for strict checklist compliance, the leave/reassignment observation remains the only unperformed Sprint 4 verification item.

Sprint Result

Sprint 4 implementation is COMPLETE.

The core Sprint 4 learning objectives and Definition of Done knowledge points are satisfied and demonstrated in practice.

Strict full verification is pending one final minimal observation from the Master Guide: stop one of the two consumers and observe partition reassignment to the remaining consumer.

No final manual offset strategy, reliable-processing semantics, DLQ, Parquet, DuckDB, or later-sprint infrastructure was added.

Next Session

Do not repeat Sprint 0–3 verification.

Do not rebuild the Sprint 4 consumer.

If strict Master Guide completion is required, perform only the single remaining Sprint 4 verification:

run two consumers in the same group

stop one consumer with Ctrl+C

observe through on_revoke/on_assign that the remaining consumer receives the released partition(s)

Then mark Sprint 4 COMPLETE AND VERIFIED in PROJECT_STATE.md.

After that, begin Sprint 5 only according to PROJECT_MASTER_GUIDE.md and PROJECT_STATE.md, teaching the new offset/reliable-processing concepts before implementation and avoiding DLQ, Parquet, DuckDB, or other later-sprint scope until required.

2026-08-24 — Sprint 4 Final Verification

Session Goal

Perform only the single strict Sprint 4 verification item that remained: stop one of two consumers in the same group and observe reassignment of its partition to the remaining consumer.

Completed

Ran consumer-a and consumer-b with the same group.id: sprint4-final-verification.

Observed consumer-a initially own P0, P1, P2.

After consumer-b joined, observed a rebalance:

consumer-a -> P0, P1

consumer-b -> P2

Stopped consumer-b with Ctrl+C. consumer-b revoked P2 and closed gracefully.

Observed the remaining consumer-a rebalance again:

consumer-a revoked P0, P1

consumer-a was reassigned P0, P1, P2

This directly verified that when a consumer leaves the group, its released partition is reassigned to the remaining group member.

Sprint Result

Sprint 4 — Partitions, Keys, and Consumer Groups is COMPLETE and VERIFIED.

No additional Sprint 4 verification is required.

Next Session / Current Step

Begin Sprint 5 — Manual Offsets and At-Least-Once Semantics.

Start with the concepts of current consumer position, committed offset, auto commit, manual commit, commit timing, at-most-once, at-least-once, and replay after crash before changing the consumer code.

Do not begin DLQ, Parquet, deduplication, Kafka transactions, DuckDB, or later-sprint work.

2026-08-24 — Sprint 5

Session Goal

Complete Sprint 5 — Manual Offsets and At-Least-Once Semantics — through the real consumer implementation, understand commit timing and failure semantics, verify replay behavior, and avoid jumping ahead to DLQ, Parquet, deduplication, or later-sprint work.

Completed

Started Sprint 5 only after Sprint 4 was fully COMPLETE and VERIFIED.

Reviewed the Sprint 5 scope and Definition of Done from PROJECT_MASTER_GUIDE.md before implementation.

Learned and clarified the new reliability concepts before changing the consumer code:

current consumer position

committed offset

automatic offset commits

manual offset commits

commit timing

at-most-once processing

at-least-once processing

replay after crash

why process-before-commit can create duplicates

why commit-before-process can create message loss

Clarified the distinction between the consumer's current in-memory position and the consumer group's committed Kafka checkpoint.

Clarified that committing a consumed message stores the next offset to consume. For example, after successfully processing offset 42, the committed position becomes 43.

Confirmed the intended Sprint 5 processing order:

poll

process

commit

Changed src/consumer/app.py to disable automatic commits:

enable.auto.commit = False

Added explicit manual commits after successful processing using:

consumer.commit(message=message, asynchronous=False)

Used synchronous commits intentionally for Sprint 5 so the relationship between processing, commit completion, crash timing, and replay remains explicit and easy to reason about. No throughput optimization was introduced prematurely.

Refactored the existing message-decoding and logging logic into a small processing function:

process_message(message, client_id)

The processing function contains the existing key decoding, JSON parsing, and event logging behavior.

Kept the reliable-processing flow visible and simple:

poll

process_message

commit

No class hierarchy, processor abstraction, framework, retry system, or other premature abstraction was introduced.

Added deliberate failure injection at the three Sprint 5 positions required by the Master Guide:

before processing

after processing but before commit

after commit

Added CLI-controlled boolean flags using argparse action="store_true" rather than type=bool:

--crash-before-processing

--crash-after-processing

--crash-after-commit

The final conceptual consumer flow is:

poll

optional crash before processing

process_message

optional crash after processing / before commit

manual commit

optional crash after commit

At-Least-Once Verification

Used a dedicated consumer group for the Sprint 5 failure experiment:

sprint5-at-least-once

First ran the consumer without failure injection so the group established a real committed checkpoint.

Observed a successfully processed record on:

partition=2

offset=16

A later normal record was also processed at offset 17 before that consumer run was stopped.

Then ran the same group with --crash-after-processing.

Observed the consumer process and print:

partition=2

offset=18

and then terminate deliberately with:

RuntimeError: Crash after processing

Because the crash occurred after process_message() and before consumer.commit(), the new offset had not been committed.

Restarting the same consumer group without producing a new record demonstrated replay of the uncommitted record, providing the required evidence that processing before commit can cause the same Kafka record to be delivered again after a crash.

This verified the core at-least-once behavior required by Sprint 5:

processing may happen more than once

an uncommitted record is replayable after restart

possible duplicate processing is accepted in preference to silently losing the event

Clarified that the project is not claiming exactly-once semantics.

Also clarified that event_id values from separate deterministic producer runs can repeat because of the deterministic generator design. For the Kafka replay experiment, partition plus offset is therefore the strongest identity for proving that the same Kafka record was replayed.

Avoided turning the Sprint 5 learning into repeated terminal experiments once the core replay behavior was understood and demonstrated.

The additional before-processing and after-commit failure points remain available in the real consumer implementation for the required failure model, but no unnecessary sequence of repetitive manual experiments was performed after the semantics were understood.

Testing and Verification

Ran the project test suite initially with:

python -m pytest -q

This exposed the already-known repository import-path inconsistency from the Sprint 3 producer layout:

tests import src.producer.generator

src/producer/generator.py imports contracts.events as a package rooted at src

The initial test collection therefore failed with:

ModuleNotFoundError: No module named 'contracts'

No import refactor was performed because this is an existing repository-layout issue and was not a Sprint 5 reliability bug or a sufficient reason for scope expansion.

Ran the suite using the repository's compatible src-root invocation:

PYTHONPATH=src python -m pytest -q

All tests passed.

Documentation Decision

PROJECT_MASTER_GUIDE.md suggests documenting the failure experiment in something such as docs/failure-semantics.md.

A separate failure-semantics document was intentionally not created because it would duplicate information already understood and recorded in the project progress documents.

The project documentation policy for the current development stage remains:

DAILY_REPORT.md records what was done, learned, verified, and decided during the work.

PROJECT_STATE.md records the official sprint status, evidence, current repository state, and next required work.

Separate documentation files should be created only when they provide an actual ongoing project or portfolio benefit rather than documenting every learned concept mechanically.

This keeps documentation useful and avoids documentation sprawl.

Learning Workflow Adjustments

Do not turn a concept that is already understood into a long series of terminal copy/paste experiments.

Use the minimum real experiment required to establish the new behavior and satisfy the Definition of Done.

Prefer evolving the real project code over disposable experiments when the real implementation can demonstrate the concept safely.

Preserve learner-written core Python logic while providing incidental configuration or mechanical syntax directly when appropriate.

Do not introduce abstractions merely because the code could be made more generic. Keep the implementation aligned with the current sprint's learning objective.

Do not create a separate documentation file for every concept. Record implementation progress and sprint evidence in DAILY_REPORT.md and PROJECT_STATE.md unless a dedicated document has clear future value.

Sprint Result

Sprint 5 — Manual Offsets and At-Least-Once Semantics is COMPLETE and VERIFIED.

The Sprint 5 Definition of Done is satisfied in practice:

the student can explain why commit timing matters

the student understands the difference between at-most-once and at-least-once processing

the student can explain why processing before commit can create duplicate processing

the student can explain why committing before processing can create message loss

automatic commits are disabled

manual commits occur only after successful processing

failure injection exists before processing, after processing/before commit, and after commit

replay after a crash before commit was demonstrated with the real Kafka consumer

no exactly-once claim exists

deduplication was not implemented prematurely

Parquet, Kafka transactions, and later-sprint components were not introduced

the project test suite passes with the repository-compatible PYTHONPATH=src invocation

Current Repository Notes

Sprint 5 modified:

src/consumer/app.py

The consumer now includes:

manual offset commits

process_message()

--crash-before-processing

--crash-after-processing

--crash-after-commit

The existing producer/package import-path inconsistency remains intentionally unchanged. The compatible producer/test invocation continues to use src as the package root where required, for example:

PYTHONPATH=src python -m producer.app

PYTHONPATH=src python -m pytest -q

No import/package refactor should be performed solely for cleanup unless a later sprint exposes a genuine blocking problem or red flag.

Next Session

Begin Sprint 6 — Validation Failures and DLQ.

Before implementation, read the exact Sprint 6 scope and Definition of Done from PROJECT_MASTER_GUIDE.md and inspect the actual updated repository.

Start with the new concepts before code:

poison messages

DLQ pattern

recoverable vs non-recoverable failures

why malformed or invalid event data must not crash the consumer forever

why DLQ is not a generic exception bucket

preserving source Kafka metadata for debugging

Do not jump ahead to Parquet, DuckDB, deduplication, schema evolution, retries, or later-sprint infrastructure.

Before creating the DLQ topic, resolve the existing documentation naming inconsistency between the earlier frozen project name orders.events.dlq.v1 and the Sprint 6 Master Guide text order-events-dlq-v1. Do not create two DLQ topics and do not silently choose a new naming convention without reconciling the project documents first.
2026-08-25 — Sprint 6

Session Goal

Complete Sprint 6 — Validation Failures and DLQ — using the real consumer implementation, ensure poison messages neither crash the consumer forever nor disappear silently, preserve enough source metadata for debugging, and perform only the minimum real Kafka verification required by the Sprint 6 Definition of Done.

Completed

Inspected the actual uploaded repository ZIP before implementation and read PROJECT_MASTER_GUIDE.md, LEARNING_PROFILE.md, PROJECT_STATE.md, and DAILY_REPORT.md in full.

Confirmed from PROJECT_STATE.md that Sprint 0 through Sprint 5 were COMPLETE and VERIFIED and that no completed-sprint verification needed to be repeated.

Reviewed the exact Sprint 6 scope and Definition of Done from PROJECT_MASTER_GUIDE.md.

Resolved the existing DLQ topic naming inconsistency before creating any topic.

The earlier frozen project decision in PROJECT_STATE.md defines:

orders.events.dlq.v1

The Sprint 6 text in PROJECT_MASTER_GUIDE.md also contained the alternate name:

order-events-dlq-v1

The project already uses the canonical dotted naming convention for the main topic:

orders.events.v1

Therefore the existing frozen project decision was preserved and the single canonical DLQ topic name for the current design is:

orders.events.dlq.v1

No second DLQ topic was created and no new naming convention was introduced.

Learned and clarified the new Sprint 6 concepts before connecting the implementation:

poison messages

validation failures

DLQ pattern

recoverable vs non-recoverable failures

why invalid event data should not be retried forever

why infrastructure failures and bad data are different failure categories

why DLQ must not become a generic except Exception bucket

why source Kafka metadata must be preserved for debugging

why the source offset can be committed only after DLQ publication is confirmed successful

Clarified the poison-message failure mode:

A Kafka record can be delivered successfully by Kafka while its payload is permanently invalid for the application contract.

Retrying the same malformed or contract-invalid record cannot make the payload become valid.

Without a safe poison-message path, an invalid record can repeatedly fail and block following valid records on the same partition.

Connected the existing Sprint 2 Pydantic contract layer to the real Sprint 5 consumer.

Updated process_message(message, client_id) so incoming Kafka values are validated through the existing event_adapter rather than only parsed with json.loads().

The consumer now uses:

event_adapter.validate_json(message.value())

This combines JSON parsing with the real versioned event-contract validation and returns the appropriate validated Pydantic event model.

Updated event field access from dictionary indexing to Pydantic-model attribute access for:

event_id

event_type

order_id

This means the consumer now distinguishes between syntactically valid JSON and an event that is actually valid according to the project contract.

Added explicit Pydantic ValidationError handling for poison data.

The consumer catches only ValidationError for the DLQ path rather than using a broad:

except Exception

This preserves the Sprint 6 distinction between invalid event data and unrelated application/infrastructure failures.

Added the canonical DLQ topic constant:

orders.events.dlq.v1

Added a confluent-kafka Producer to the consumer application so invalid source records can be published to the DLQ.

Implemented build_dlq_record(message, error).

The DLQ record preserves:

original_payload

validation_error

source_topic

source_partition

source_offset

failed_at

The original payload is decoded with UTF-8 using errors="replace" so even malformed or non-decodable input can still be represented safely for debugging.

The failure timestamp is recorded in UTC using an ISO 8601 timestamp.

Implemented publish_to_dlq(producer, dlq_record).

The DLQ record is serialized to JSON and published to orders.events.dlq.v1.

Added delivery confirmation using a confluent-kafka delivery callback.

The callback records either:

successful delivery confirmation

or

a delivery error

Used producer.flush() to wait for outstanding DLQ delivery work to complete before allowing the source record to be committed.

Added explicit failure checks so publish_to_dlq() raises RuntimeError when:

DLQ publication does not complete

Kafka reports a delivery error

delivery is not confirmed

Connected the DLQ path to the existing manual-offset consumer flow.

The resulting invalid-record flow is:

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

The critical source/DLQ ordering is now:

validation fails

DLQ publication is attempted

DLQ delivery is confirmed

only then is the source offset committed

If publish_to_dlq() fails, its exception occurs before consumer.commit(), so the source offset is not committed.

This preserves the existing at-least-once safety principle from Sprint 5: an infrastructure failure while trying to quarantine bad data must not silently make the original Kafka record disappear.

No generic retry framework was introduced.

No automatic DLQ replay service was introduced.

No DLQ UI was introduced.

No Parquet, DuckDB, deduplication, schema-evolution system, Kafka transaction layer, or later-sprint infrastructure was introduced.

Sprint 6 Verification

Created exactly one DLQ topic using the resolved canonical name:

orders.events.dlq.v1

The topic was created locally with:

1 partition

replication factor 1

Used a dedicated consumer group for the Sprint 6 verification:

sprint6-verification

Used the client id:

sprint6-consumer

The consumer was assigned all three source partitions:

orders.events.v1[0]

orders.events.v1[1]

orders.events.v1[2]

Performed one focused verification sequence containing exactly the three required invalid-record cases followed by one valid event.

All four records used the same Kafka key:

order-sprint6

This intentionally kept all four records on the same source partition so the experiment could directly prove that poison data does not permanently block a later valid record in that partition.

Observed source records:

partition=0 offset=2367

malformed JSON

Result:

published to DLQ

DLQ delivery confirmed

source record committed

partition=0 offset=2368

valid JSON but missing required payload.customer_id

Result:

published to DLQ

DLQ delivery confirmed

source record committed

partition=0 offset=2369

unsupported schema_version=2

Result:

published to DLQ

DLQ delivery confirmed

source record committed

partition=0 offset=2370

valid order_created event

event_id=33333333-3333-3333-3333-333333333333

order_id=order-sprint6

Result:

processed normally by the main consumer after the three poison records

The consumer output directly showed:

DLQ record published and source committed: partition=0 offset=2367

DLQ record published and source committed: partition=0 offset=2368

DLQ record published and source committed: partition=0 offset=2369

consumer=sprint6-consumer topic=orders.events.v1 partition=0 offset=2370 key=order-sprint6 event_id=33333333-3333-3333-3333-333333333333 event_type=order_created order_id=order-sprint6

Consumed exactly three records from orders.events.dlq.v1 and verified that each contained the required debugging metadata.

DLQ record 1 preserved the malformed original payload and a Pydantic json_invalid validation error.

Its source metadata showed:

source_topic=orders.events.v1

source_partition=0

source_offset=2367

DLQ record 2 preserved the original JSON and a Pydantic missing-field error for:

order_created.payload.customer_id

Its source metadata showed:

source_topic=orders.events.v1

source_partition=0

source_offset=2368

DLQ record 3 preserved the original JSON and a Pydantic literal validation error showing that schema_version must be 1 and the supplied value was 2.

Its source metadata showed:

source_topic=orders.events.v1

source_partition=0

source_offset=2369

All three DLQ records also contained failed_at timestamps in UTC ISO 8601 form.

The verification therefore demonstrated the full required poison-message behavior on one ordered partition:

malformed JSON

-> DLQ

missing required field

-> DLQ

unsupported schema version

-> DLQ

following valid event

-> processed normally

This directly proved that invalid events are traceable, poison data does not create an infinite processing loop, and valid records behind poison data continue to flow.

Testing and Verification

Ran the project suite first with:

python -m pytest -q

This reproduced the already-known repository import-path inconsistency:

ModuleNotFoundError: No module named 'contracts'

The failure occurred during test collection because tests import src.producer.generator while producer code imports contracts.events with src as the package root.

This is the same existing repository-layout issue already documented before Sprint 6 and is not a new Sprint 6 regression.

No import refactor was performed because there is still no real blocking problem or red flag that justifies scope expansion.

Ran the suite with the repository-compatible invocation:

PYTHONPATH=src python -m pytest -q

Result:

16 passed in 0.04s

A repeated run also passed:

16 passed in 0.03s

No additional terminal experiments were performed after the Sprint 6 Definition of Done was demonstrated.

Learning Workflow Adjustments

When introducing a new coding concept, explain the concept and the required mental model first, then provide the complete code for that implementation step in one piece, and only afterward explain the code line by line or section by section.

Do not construct a new function incrementally across several messages when the learner does not yet understand the whole concept. A complete implementation followed by explanation is clearer and avoids unnecessary cognitive overhead.

Continue using only the minimum real terminal verification required by the Definition of Done. Do not expand a completed proof into a large matrix of repetitive experiments.

Keep distinguishing data-quality failures from infrastructure/application failures. Do not use broad exception handling merely to make the consumer continue running.

Continue preserving learner-written core Python logic while providing mechanical configuration, shell syntax, and low-value plumbing directly when appropriate.

Documentation Decision

No separate DLQ design document was created.

Sprint progress, implementation decisions, and verification evidence remain recorded in:

DAILY_REPORT.md

PROJECT_STATE.md

A separate document should be introduced only if it has a real future operational, architectural, or portfolio purpose.

Sprint Result

Sprint 6 — Validation Failures and DLQ is COMPLETE and VERIFIED.

The Sprint 6 Definition of Done is satisfied in practice:

invalid contract events are traceable in orders.events.dlq.v1

malformed JSON is quarantined rather than crashing the consumer indefinitely

missing required contract fields are quarantined

unsupported schema versions are quarantined

DLQ records preserve the original payload, validation error, source topic, source partition, source offset, and failure timestamp

source offsets are committed only after confirmed DLQ publication

DLQ publication failure occurs before the source commit and therefore cannot silently discard the source record

only ValidationError is routed through the poison-data DLQ path; the implementation does not use a generic except Exception DLQ bucket

three poison records on the same partition did not prevent the following valid event from being processed

there is no infinite retry loop for records that cannot become valid

no generic retry framework, replay service, Parquet sink, DuckDB layer, deduplication, or other later-sprint work was introduced

the full existing project test suite passes using the repository-compatible PYTHONPATH=src invocation

Current Repository Notes

Sprint 6 modifies the real consumer path in:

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

The existing import/package-layout inconsistency remains intentionally unchanged.

Continue using the repository-compatible commands where required, including:

PYTHONPATH=src python -m producer.app

PYTHONPATH=src python -m pytest -q

Do not perform a package/import refactor solely for cleanup unless a future sprint exposes a genuine blocking issue.

Next Session

Update PROJECT_STATE.md so Sprint 6 is officially recorded as COMPLETE and VERIFIED and the current step advances to Sprint 7.

Then begin Sprint 7 — Micro-Batched Parquet Sink only after inspecting the updated repository and reading PROJECT_MASTER_GUIDE.md, LEARNING_PROFILE.md, PROJECT_STATE.md, and DAILY_REPORT.md.

Start Sprint 7 with the new concepts before implementation:

Parquet

columnar storage

micro-batching

small-files problem

atomic local file publishing

relationship between durable output and Kafka offset commits

Do not jump ahead to object storage, Iceberg, a compaction service, DuckDB analytics, deduplication, or benchmark-driven optimization before the Sprint 7 scope requires it.

2026-08-25 — Sprint 7

Session Goal

Learn the storage and commit-boundary concepts required by Sprint 7, then build and verify a micro-batched Parquet sink without introducing later-sprint analytics, deduplication, exactly-once claims, object storage, or unnecessary infrastructure.

Repository / Planning Check

Started from the uploaded full repository ZIP rather than relying only on prior conversational state.

Read PROJECT_MASTER_GUIDE.md, LEARNING_PROFILE.md, PROJECT_STATE.md, and DAILY_REPORT.md before starting implementation.

Confirmed from PROJECT_STATE.md that Sprint 0 through Sprint 6 were COMPLETE and VERIFIED and that Sprint 7 — Micro-Batched Parquet Sink was the next planned sprint.

Read the exact Sprint 7 scope and Definition of Done from PROJECT_MASTER_GUIDE.md before writing code.

Confirmed the canonical Kafka topics remained:

orders.events.v1

orders.events.dlq.v1

Confirmed the repository-compatible test invocation remained:

PYTHONPATH=src python -m pytest -q

The existing package/import-layout inconsistency was intentionally left unchanged because it did not block Sprint 7 and did not justify an unrelated refactor.

Concepts Learned

Learned and clarified the purpose of Parquet as durable analytical storage rather than a replacement for Kafka.

Learned the difference between row-oriented application objects and columnar storage.

Understood why Parquet is useful for analytical workloads that often scan many rows but only selected columns.

Learned the small-files problem and why writing one Parquet file per Kafka event would technically work but produce a poor analytical storage layout.

Learned micro-batching as the pattern:

multiple Kafka records

-> in-memory batch

-> one or a small number of Parquet files

Learned that a buffered record is not yet durable and therefore is not safe to commit in Kafka.

Established the key Sprint 7 mental model:

BUFFERED != PROCESSED

DURABLY PUBLISHED = SAFE TO COMMIT

Learned why the Parquet sink needs a stable explicit schema instead of relying on per-batch type inference.

Learned that payload-specific fields can be nullable while envelope and ingestion metadata fields remain required.

Learned to preserve Decimal monetary values instead of converting amount to float.

Learned the difference between Kafka partitioning and filesystem / Parquet dataset partitioning.

Kafka partitions remain responsible for ordering, offsets, and consumer parallelism.

The initial Parquet dataset is partitioned only by:

event_date

Learned that event_date is derived from event occurred_at rather than ingestion time.

Learned why Kafka metadata should be preserved in the analytical sink for traceability:

kafka_topic

kafka_partition

kafka_offset

ingested_at

Learned that Kafka committed positions represent the next offset to consume.

For example, if the highest durably published source record on a partition is offset 2377, the safe committed position is 2378.

Learned atomic local file publishing using a temporary path followed by rename into the final dataset path.

The intended publish boundary is:

write temp file

-> successful Parquet write

-> atomic rename into final event_date directory

-> only then Kafka offset commit

Understood why a temporary or incomplete file must not appear as a final .parquet file inside the analytical dataset.

Learned the failure tradeoff of at-least-once storage:

a crash after durable file publication but before Kafka commit can produce duplicate raw rows on replay

but committing before durable storage can cause silent data loss

The project intentionally prefers possible duplicates over silent loss.

No exactly-once claim was introduced.

Implementation

Added a new Parquet sink module:

src/storage/parquet_sink.py

Implemented normalization from validated Pydantic event objects into one stable analytical row shape.

The normalized sink schema includes the common event envelope:

event_id

event_type

schema_version

occurred_at

order_id

It also includes payload-specific nullable fields for the existing contracts, including:

customer_id

amount

currency

item_count

payment_method

transaction_id

reason

carrier

tracking_id

Used the actual current contract field names from src/contracts/events.py, including:

reason

carrier

rather than introducing unnecessary renamed sink-only fields.

Added ingestion / Kafka metadata columns:

kafka_topic

kafka_partition

kafka_offset

ingested_at

event_date

Added an explicit PyArrow schema instead of allowing each batch to infer its own types.

Important storage types include:

event_id as string

schema_version as integer

occurred_at as UTC timestamp

amount as Decimal-compatible Arrow decimal type

kafka_partition as integer

kafka_offset as int64

ingested_at as UTC timestamp

event_date as date

Implemented conversion from normalized Python rows into a PyArrow Table using the stable schema.

Implemented Parquet publication that:

groups rows by event_date when needed

writes each date group to data/temp

uses collision-safe UUID-based file names

writes a temporary file first

publishes only after successful write by renaming into the final event_date partition directory

cleans temporary files after normal Python exceptions where possible

returns the final published file paths

The final dataset layout follows the Sprint 7 design:

data/bronze/order_events/event_date=YYYY-MM-DD/batch_<uuid>.parquet

Temporary work remains outside the published dataset under:

data/temp

Added a new micro-batch helper:

src/consumer/batch.py

The MicroBatch tracks:

normalized rows waiting for durable publication

the highest safe next Kafka offset for each (topic, partition)

batch start time

max record count

max wait time

Configured the current consumer policy as:

MAX_BATCH_RECORDS = 100

MAX_BATCH_WAIT_SECONDS = 5.0

The batch can therefore flush because it reached the maximum record count or because a partial batch has waited long enough.

The wait-time measurement uses a monotonic clock so elapsed-time decisions are not affected by wall-clock changes.

Updated the real consumer path in:

src/consumer/app.py

process_message() now returns the validated Pydantic event so it can be normalized into the analytical sink row.

Valid events no longer receive an immediate source commit simply because validation and logging succeeded.

The new valid-event path is conceptually:

poll

-> Pydantic validation

-> normalize event

-> add row to MicroBatch

-> flush based on batch policy

-> publish Parquet durably

-> commit safe next offsets for all relevant Kafka partitions

-> clear the in-memory batch

Implemented multi-partition offset tracking using TopicPartition objects.

A single micro-batch can contain records from several Kafka partitions.

After durable publication, the consumer commits the safe next offset independently for each partition represented in the batch.

The commit order is intentionally:

publish_rows()

-> synchronous Kafka commit

-> batch.clear()

If Parquet publication raises an exception, Kafka commit is not reached and the batch is not cleared.

This preserves the at-least-once safety boundary required by Sprint 7.

DLQ / Batch Interaction

Identified an important interaction between the Sprint 6 DLQ flow and the new Sprint 7 delayed batch commits.

Before micro-batching, a poison record could be committed immediately after confirmed DLQ publication because earlier valid records had already been committed individually.

With micro-batching, an earlier valid record may still exist only in RAM when a later poison record is encountered on the same partition.

Committing the poison record immediately could advance the source position past earlier non-durable valid records and cause silent loss after a crash.

The required safety rule is therefore:

if a poison record arrives while a valid batch is pending, make the earlier valid batch durable and commit its safe positions before allowing the later poison source record to advance the partition position.

The canonical DLQ topic remains:

orders.events.dlq.v1

No DLQ replay service, generic retry framework, Kafka transactions, or exactly-once layer was added.

Testing

Added Sprint 7 storage / batching tests in:

tests/test_parquet_sink.py

The Sprint 7 tests verify:

successful publication creates a readable Parquet file

published Parquet uses the expected stable schema

written rows preserve expected values such as Kafka offsets and order IDs

repeated publication uses different collision-safe file names

MicroBatch tracks the next offset independently per Kafka partition

10,000 input events with a 100-record batch size produce 100 Parquet files rather than 10,000 files

temporary / incomplete files under data/temp are outside the published analytical dataset

an injected Parquet publication failure occurs before source offset commit

an injected publication failure leaves the batch pending rather than clearing it

During the failure-semantics test, an initial monkeypatch targeted an imported module name that was not the exact global lookup used by flush_batch().

The test was corrected to replace the publish_rows global used directly by flush_batch(), allowing the intended failure path to be tested without modifying production behavior merely to satisfy the test.

The resulting test proved the required order:

publish failure

-> no Kafka commit

-> batch remains pending

Verification

Ran the full project suite with the repository-compatible command:

PYTHONPATH=src python -m pytest -q

Final result:

22 passed

No package/import refactor was required.

Integration Verification

Performed one focused end-to-end Sprint 7 verification instead of a large matrix of repetitive terminal experiments.

Cleaned only generated local Parquet output before the experiment:

rm -rf data/bronze data/temp

Started a dedicated Sprint 7 consumer with:

client id:

sprint7-consumer

consumer group:

sprint7-verification

The consumer was assigned all three partitions:

orders.events.v1[0]

orders.events.v1[1]

orders.events.v1[2]

Started the consumer before the producer because the current consumer configuration uses:

auto.offset.reset=latest

Produced exactly 12 deterministic events using:

PYTHONPATH=src python -m producer.app --event-count 12 --seed 77 --generation-rate 0

Producer result:

Successfully delivered 12 events

The consumer received all 12 records across the three Kafka partitions.

Observed source offsets in the batch included:

partition 0:

2371 through 2377

partition 1:

6 through 7

partition 2:

19 through 21

After the batch wait policy triggered, the consumer printed:

Batch published and committed: records=12 files=1 positions=orders.events.v1[0]=2378, orders.events.v1[1]=8, orders.events.v1[2]=22

This directly verified the intended next-offset semantics:

partition 0 last durable offset 2377 -> committed position 2378

partition 1 last durable offset 7 -> committed position 8

partition 2 last durable offset 21 -> committed position 22

The batch produced exactly one final Parquet file:

data/bronze/order_events/event_date=2026-01-01/batch_4b051b80-a26a-46a1-972a-61f29f5dd2c5.parquet

The event_date value matched the deterministic generator event time rather than the wall-clock date of the verification session.

Read the generated file back with PyArrow.

Observed:

parquet_files=1

rows=12

total_rows=12

The stored Kafka offsets were:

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

The offsets are not expected to form one global sequence because Kafka offsets are independent per partition.

The experiment therefore proved the complete required path:

Producer

-> Kafka

-> Consumer

-> validation

-> normalization

-> micro-batch

-> Parquet

-> durable publication

-> partition-aware Kafka commit

Sprint 7 Definition of Done Verification

Producer -> Kafka -> Consumer -> Parquet works end to end.

Successful flush produces readable Parquet.

A tested write failure does not commit source offsets.

A tested write failure does not clear the pending batch.

Temporary / incomplete files remain outside the published analytical dataset.

The implementation does not create one file per event.

The 10,000-event test produced 100 files with a 100-record batch size rather than 10,000 files.

Published file names are collision-safe through UUID-based names and are covered by tests.

The initial layout is simple and explainable:

data/bronze/order_events/event_date=YYYY-MM-DD/batch_<uuid>.parquet

Batch boundaries and Kafka commit boundaries were explicitly learned and demonstrated.

The implementation continues to provide at-least-once semantics.

It does not claim exactly-once semantics.

Scope Discipline

Did not add DuckDB analytics.

Did not add deduplication.

Did not add exactly-once processing.

Did not add Kafka transactions.

Did not add object storage or S3.

Did not add Iceberg or Delta Lake.

Did not add a compaction service.

Did not add Schema Registry.

Did not add a DLQ replay system.

Did not add Kubernetes or cloud services.

Did not perform benchmark-driven optimization.

Did not refactor the known import/package-layout issue merely for cleanup.

Learning Summary

Sprint 7 changed the platform from a streaming pipeline that could validate and safely consume events into a pipeline that can also persist those events in a durable analytical format.

The simplified result is:

Producer

-> Kafka

-> Consumer

-> Parquet

Instead of writing one file per event, the consumer groups events into small batches and writes a much smaller number of analytical files.

The most important safety rule learned in the sprint is that Kafka offsets may advance only after the corresponding batch is durably published.

Sprint Result

Sprint 7 — Micro-Batched Parquet Sink is COMPLETE and VERIFIED.

The full project test suite currently passes with:

22 passed

using:

PYTHONPATH=src python -m pytest -q

Current Project Status

Sprint 0 — COMPLETE AND VERIFIED

Sprint 1 — COMPLETE AND VERIFIED

Sprint 2 — COMPLETE AND VERIFIED

Sprint 3 — COMPLETE AND VERIFIED

Sprint 4 — COMPLETE AND VERIFIED

Sprint 5 — COMPLETE AND VERIFIED

Sprint 6 — COMPLETE AND VERIFIED

Sprint 7 — COMPLETE AND VERIFIED

Next Session

Update PROJECT_STATE.md so Sprint 7 is officially recorded as COMPLETE and VERIFIED and the current step advances to Sprint 8.

Then begin Sprint 8 — Replay, Duplicate Delivery, and Deduplication only after inspecting the updated repository and rereading the exact Sprint 8 scope and Definition of Done from PROJECT_MASTER_GUIDE.md.

Start Sprint 8 with concepts before implementation:

logical event identity

producer duplicate

duplicate delivery

replay

raw / bronze fidelity

curated semantics

Do not jump ahead to DuckDB analytics beyond what Sprint 8 explicitly requires for curated deduplication.

Do not add Redis, Kafka transactions, distributed locks, exactly-once claims, or another database merely to hide duplicate raw data.
2026-08-26 — Sprint 8

Session Goal

Inspect the actual updated repository first, reread the exact Sprint 8 scope and Definition of Done, then implement only Replay, Duplicate Delivery, and Deduplication without introducing exactly-once infrastructure or unrelated analytics work.

Repository / Documentation Review

Opened and inspected the uploaded full repository ZIP before proposing implementation.

Read PROJECT_MASTER_GUIDE.md in full.

Read LEARNING_PROFILE.md in full.

Read PROJECT_STATE.md in full.

Read DAILY_REPORT.md in full.

Inspected the actual repository structure and the relevant implementation files, including:

src/consumer/app.py

src/consumer/batch.py

src/storage/parquet_sink.py

src/contracts/events.py

src/producer/app.py

src/producer/generator.py

tests

docker-compose.yml

pyproject.toml

Confirmed from PROJECT_STATE.md that Sprint 0 through Sprint 7 were COMPLETE AND VERIFIED and that the current step was Sprint 8 — Replay, Duplicate Delivery, and Deduplication.

Confirmed the exact Sprint 8 Master Guide scope:

producer dirty mode that can send the same logical event_id more than once

failure injection after Parquet rename and before Kafka offset commit

replay / duplicate raw rows under at-least-once delivery

DuckDB curated deduplication based on event_id

minimum duplicate metrics:

raw_count

unique_event_count

duplicate_count

verification that unique logical event IDs are preserved

Confirmed the Sprint 8 architecture should continue to state:

at-least-once

plus downstream deduplication

and must not claim exactly-once.

Concepts Learned and Clarified

Learned the distinction between logical event identity, Kafka record identity, and a stored Bronze occurrence.

The simplified identity model is:

event_id

= logical event identity

(topic, partition, offset)

= Kafka record identity

Parquet row

= one captured processing / delivery occurrence in Bronze

Clarified the difference between two important duplicate sources.

Producer duplicate:

the same logical event_id is intentionally sent more than once, producing separate Kafka records and normally separate Kafka offsets.

Replay duplicate:

the same Kafka record can be processed again because the record became durable downstream but its Kafka offset was not committed before a crash.

Clarified that Bronze is simply the raw analytical storage layer under:

data/bronze/order_events/

Bronze intentionally preserves what was received / persisted and may therefore contain duplicate logical events.

Clarified that Curated is the logical cleaned view used downstream. In Sprint 8 it is a DuckDB view rather than a new materialized Parquet directory.

Clarified that deduplication is not the same as taking the latest state of an entity.

For this event model, a real business change should normally create a new logical event with a new event_id.

A later occurrence of the same event_id is treated as another delivery / replay of the same logical event, not an UPDATE to the original event.

Therefore the curated view keeps one deterministic occurrence per event_id rather than applying a generic latest-record-wins rule.

Also clarified the current pipeline components in simple terms:

Kafka

= transport / retained event log

MicroBatch

= temporary in-memory grouping before durable publication

Parquet

= persistent analytical file format on disk

The simplified current flow is:

Producer

-> Kafka

-> Consumer

-> validation

-> MicroBatch

-> Parquet / Bronze

-> DuckDB / Curated deduplication

-> future analytics

RED FLAG — event_id Semantics

Found a real correctness issue before implementing deduplication.

The existing deterministic generator created event IDs using only:

UUID(int=event_number)

This meant different generator runs with different seeds could reuse the same event_id for different logical events simply because the events had the same position within their respective runs.

A direct comparison showed that separate seeded runs could therefore contain matching event IDs even when the logical event contents differed.

This was acceptable enough for earlier demonstrations where Kafka partition + offset was used to identify replayed Kafka records, but it became a blocking correctness issue in Sprint 8 because event_id is now the canonical deduplication key.

Fixed the event identity semantics in:

src/producer/generator.py

Added a deterministic UUID5-based event ID derived from:

seed

event_number

The intended semantics are now:

same seed + same generated event position

-> same deterministic event_id

different seed / different generated logical dataset

-> different event_id namespace values

intentional producer duplicate

-> explicitly reuse the exact same event object and event_id

Avoided uuid4 because it would break deterministic generator behavior.

Updated generator tests so different seeds are verified not to reuse event IDs in the tested datasets.

Producer Dirty Mode

Updated:

src/producer/app.py

Added a small delivery-preparation helper that keeps logical event generation separate from delivery behavior.

The generator continues to represent logical events.

The producer can now intentionally duplicate the first generated event using:

--duplicate-first-event

Example semantics:

5 generated logical events

-> 6 Kafka deliveries

-> 5 unique event_ids

This keeps the duplicate as a transport / delivery behavior rather than pretending that two separate logical events occurred.

Added:

tests/test_producer_app.py

The producer dirty-mode test verifies:

5 generated events remain 5 logical events

delivery list grows to 6 records

the duplicated records share the same event_id

unique event_id count remains 5

Producer Duplicate Integration Verification

Started Kafka after initially observing localhost:9092 connection-refused errors while the broker was not running.

Then ran a focused real integration verification with:

consumer client id:

sprint8-duplicate-consumer

consumer group:

sprint8-producer-duplicate-verification

The dirty producer was run with:

5 generated events

seed 808

generation rate 0

--duplicate-first-event

Producer result:

Dirty mode enabled: duplicating event_id=ef70f5fd-1add-5b5a-b388-a08956c16075

Successfully delivered 6 events

The consumer received six Kafka records and published one six-row Parquet batch.

The duplicated logical event appeared as two distinct Kafka records in the same Kafka partition:

partition 2 offset 22

event_id=ef70f5fd-1add-5b5a-b388-a08956c16075

partition 2 offset 23

event_id=ef70f5fd-1add-5b5a-b388-a08956c16075

The consumer durable flush reported:

records=6

files=1

and committed the safe next offsets after publication.

The resulting Parquet file was read back with PyArrow.

Observed metrics:

raw_count=6

unique_event_count=5

duplicate_count=1

This directly proved the producer-duplicate case:

5 logical events

-> 6 Kafka records

-> 6 Bronze rows

-> 5 unique event IDs

-> 1 intentional duplicate

Replay Failure Boundary

Inspected the existing Sprint 7 flush ordering in:

src/consumer/app.py

The existing safe order was already:

publish_rows()

-> Kafka commit

-> batch.clear()

The older crash hooks were not sufficient for the Sprint 8 failure scenario:

--crash-before-processing

fails before processing / publication

--crash-after-processing

fails after adding the row to memory but before durable Parquet publication

--crash-after-commit

fails after the Kafka offset is already safe

Added a new precise failure-injection flag:

--crash-after-publish-before-commit

The new failure point is intentionally:

publish_rows(rows)

-> Parquet is durable

-> injected crash

-> Kafka commit is not reached

-> batch.clear() is not reached

This creates exactly the at-least-once replay window required by Sprint 8.

Added an automated failure-boundary test in:

tests/test_parquet_sink.py

The test verifies all three required facts:

Parquet publication was invoked successfully

Kafka commit was not called

the pending batch was not cleared

A separate manual replay integration experiment was intentionally not repeated merely to inspect terminal output.

Replay itself had already been demonstrated in the earlier consumer-delivery work, and Sprint 8 now adds the exact required durable-publication-before-commit failure boundary under automated test.

The curated test described below also explicitly includes the replay-duplicate shape where the same logical event has the same Kafka partition and offset but a later ingestion occurrence.

Curated Deduplication

Added:

src/curated/dedup.py

The Sprint 8 Master Guide specifically requires DuckDB to expose a deduplicated view; it does not require materializing a new curated Parquet dataset at this stage.

Implemented a Bronze DuckDB view over the existing Parquet files.

Implemented a curated_order_events DuckDB view that groups occurrences by:

event_id

and retains one deterministic occurrence per logical event.

Deduplication uses a ROW_NUMBER window function rather than SELECT DISTINCT.

This matters because replayed occurrences can contain the same logical event_id and Kafka metadata but have a different ingested_at value, meaning the physical rows are not byte-for-byte identical.

The curated logic therefore performs semantic deduplication by logical event identity rather than whole-row equality.

The deterministic ordering was refined during discussion to express the intended semantics clearly:

ORDER BY

ingested_at,

kafka_partition,

kafka_offset

This means the curated view keeps the first observed Bronze occurrence for each logical event_id, with Kafka metadata providing deterministic tie-breaking if needed.

This was chosen instead of latest-record-wins because another occurrence of the same event_id represents another delivery of the same logical event, not a newer business-state update.

If the same event_id were ever associated with meaningfully conflicting business payloads, that would be a data-quality / identity problem rather than a reason to silently prefer the latest occurrence. Detecting conflicting duplicates is outside the required Sprint 8 scope.

Duplicate Metrics

Implemented the minimum Master Guide metrics in the curated module:

raw_count

unique_event_count

duplicate_count

The relationship is:

duplicate_count = raw_count - unique_event_count

Added:

tests/test_curated_dedup.py

The curated test constructs a focused scenario containing:

one producer duplicate

same logical event_id with different Kafka offsets

one replay-style duplicate

same logical event_id with the same Kafka partition and offset but a later ingested_at

one additional unique event

The test therefore creates:

5 Bronze rows

3 unique logical event IDs

2 duplicate occurrences

It verifies the exact metrics:

raw_count=5

unique_event_count=3

duplicate_count=2

It then verifies that curated_order_events contains exactly three rows — one per event_id.

The no-data-loss check compares the complete set of expected unique logical event IDs to the IDs present in the curated view.

This proves that deduplication removed duplicate occurrences without losing any unique logical event in the tested scenario.

DuckDB / pytz Dependency Adjustment

The first curated test execution reached the DuckDB result-fetch stage but failed when converting timezone-aware timestamps back into Python because pytz was not installed.

Observed error:

Required module 'pytz' failed to import

ModuleNotFoundError: No module named 'pytz'

Installed pytz and added it to pyproject.toml dependencies so the environment requirement is explicit and reproducible.

After this dependency fix and the deduplication ordering refinement, the full test suite passed.

Verification

Ran the repository-compatible full test command throughout the sprint:

PYTHONPATH=src python -m pytest -q

Intermediate progression:

22 passed at the end of Sprint 7

23 passed after the event_id correctness test

24 passed after the producer dirty-mode test

25 passed after the replay failure-boundary test

26 passed after the curated deduplication test and pytz dependency fix

Final result:

26 passed

Sprint 8 Definition of Done Verification

Bronze can contain duplicates intentionally.

Verified directly with the producer dirty-mode integration run:

raw_count=6

unique_event_count=5

duplicate_count=1

Producer can send the same logical event_id more than once.

Verified by test and by the real Kafka / Parquet integration run.

The required replay failure boundary exists after durable Parquet publication and before Kafka offset commit.

Verified by automated failure-semantics testing.

At-least-once replay remains possible because an uncommitted Kafka source position can be delivered again after restart.

The curated layer exposes one logical event per event_id.

Verified with DuckDB tests containing both producer-duplicate and replay-duplicate shapes.

The curated scenario preserves all unique logical event IDs.

Verified by comparing the expected unique event ID set with the curated result set.

The minimum duplicate metrics exist and are tested:

raw_count

unique_event_count

duplicate_count

The documented system semantics are explicitly:

at-least-once ingestion

plus downstream deduplication

The project does not claim exactly-once semantics.

Scope Discipline

Did not add Redis deduplication state.

Did not add Kafka transactions.

Did not add distributed locks.

Did not add a new database solely for deduplication.

Did not add Schema Registry.

Did not add S3 / object storage.

Did not add Iceberg or Delta Lake.

Did not add Kubernetes or cloud services.

Did not add a compaction service.

Did not begin the broader Sprint 9 analytics capabilities.

Did not perform an import/package refactor merely for cleanup.

Learning Summary

Sprint 8 changed duplicates from an accidental failure mode into an intentional, measurable, and explainable platform behavior.

The simple model is now:

Producer

-> Kafka

-> Consumer

-> MicroBatch

-> Parquet / Bronze

-> DuckDB / Curated

Bronze means:

store the occurrences that were actually persisted, even when a logical event appears more than once.

Curated means:

present one logical event per event_id to downstream analytical consumers.

The most important delivery lesson is:

at-least-once does not mean data loss, but it can mean duplicates.

The platform therefore does not try to hide that fact or claim exactly-once behavior.

Instead it keeps faithful raw data and applies explicit downstream deduplication before analytics.

The most important identity lesson is:

event_id

identifies the logical event

while Kafka partition + offset

identifies a specific Kafka record.

The most important storage lesson reinforced during the sprint is:

Kafka

= transport / retained log

MicroBatch

= temporary grouping in memory

Parquet

= persistent analytical storage

Sprint Result

Sprint 8 — Replay, Duplicate Delivery, and Deduplication is COMPLETE and VERIFIED.

The full project test suite currently passes with:

26 passed

using:

PYTHONPATH=src python -m pytest -q

Current Project Status

Sprint 0 — COMPLETE AND VERIFIED

Sprint 1 — COMPLETE AND VERIFIED

Sprint 2 — COMPLETE AND VERIFIED

Sprint 3 — COMPLETE AND VERIFIED

Sprint 4 — COMPLETE AND VERIFIED

Sprint 5 — COMPLETE AND VERIFIED

Sprint 6 — COMPLETE AND VERIFIED

Sprint 7 — COMPLETE AND VERIFIED

Sprint 8 — COMPLETE AND VERIFIED

Next Session

Update PROJECT_STATE.md so Sprint 8 is officially recorded as COMPLETE AND VERIFIED and the current step advances to Sprint 9.

Then begin Sprint 9 — DuckDB Analytics only after rereading its exact scope and Definition of Done from PROJECT_MASTER_GUIDE.md.

Sprint 9 should build on the curated deduplicated event view rather than querying duplicate-prone Bronze rows for business metrics.

Start Sprint 9 with the required concepts before implementation:

querying Parquet directly

partition discovery

partition pruning

curated views

event-lifecycle reconstruction

window functions on events

Do not turn Sprint 9 into a dashboard, BI platform, new database server, or complex dimensional warehouse.
2026-08-26 — Sprint 9

Session Goal

Inspect the actual updated repository, reread the exact Sprint 9 scope and Definition of Done from PROJECT_MASTER_GUIDE.md, then implement and verify DuckDB analytics over the existing Bronze / Curated architecture without expanding into a dashboard, BI platform, or new database server.

Repository Inspection Before Implementation

Opened and inspected the uploaded full repository ZIP before proposing Sprint 9 changes.

Read in full:

PROJECT_MASTER_GUIDE.md

LEARNING_PROFILE.md

PROJECT_STATE.md

DAILY_REPORT.md

Inspected the actual repository structure and the relevant implementation, especially:

src/curated/dedup.py

src/storage/parquet_sink.py

src/consumer/app.py

src/consumer/batch.py

src/contracts/events.py

src/producer/generator.py

src/producer/app.py

tests/

pyproject.toml

docker-compose.yml

Confirmed from the repository and project state that Sprint 0 through Sprint 8 were COMPLETE and VERIFIED before Sprint 9 began.

Confirmed the last verified full-suite result before Sprint 9 was:

PYTHONPATH=src python -m pytest -q

26 passed

Sprint 9 Scope Confirmed from the Master Guide

Objective:

Prove the event stream creates a useful data product and learn query-on-files without repeating the PostgreSQL warehouse architecture.

Required learning topics:

querying Parquet directly

partition discovery

partition pruning

curated views

event-lifecycle reconstruction

window functions on events

Required implementation:

version-controlled SQL

deduplicated event view

order lifecycle reconstruction

meaningful metrics

anomaly queries

Minimum target:

At least five analytical capabilities with actual business meaning.

Required verification:

deterministic seed dataset

known-answer analytics tests

mixed Parquet files / partitions

queries operate on fresh regenerated data

Definition of Done:

At least five meaningful analytics exist.

No new database server is required.

Queries are documented in the demo.

Existing Bronze / Curated Model Confirmed

Confirmed that Bronze remains the faithful Parquet storage layer and may intentionally contain duplicate occurrences under at-least-once ingestion semantics.

Confirmed the Bronze layout is partitioned by event date using directories shaped like:

data/bronze/order_events/event_date=YYYY-MM-DD/*.parquet

Confirmed that src/curated/dedup.py already provides:

bronze_order_events

curated_order_events

Confirmed curated deduplication is based on event_id and keeps one logical event per event_id.

Confirmed the retained occurrence is selected deterministically by:

ingested_at

then Kafka partition

then Kafka offset

Confirmed duplicate metrics already exist:

raw_count

unique_event_count

duplicate_count

Important Correctness Red Flag Found Before Lifecycle Analytics

Found that Sprint 8 had correctly made event_id deterministic and seed-aware, but generated order_id values still restarted from order-000001 for every seed.

This meant two logically different generated datasets could contain different orders with the same order_id.

That was not a deduplication problem because deduplication uses event_id, but it would become a correctness problem in Sprint 9 because lifecycle reconstruction groups events by order_id.

Example problem:

seed 42 -> order-000001

seed 99 -> order-000001

Those are different logical orders and must not be reconstructed as one lifecycle when multiple generated runs coexist in Bronze.

Correctness Fix Implemented

Changed generated order identity so the seed participates in order_id.

The resulting shape is now like:

order-17-000001

order-42-000001

order-99-000001

This preserves both required properties:

same seed + same logical order -> same deterministic order_id

different seeds -> different order_ids

Added a generator test proving order IDs from different seeds are disjoint.

Verification after the identity fix:

27 passed

Concepts Learned and Clarified

Querying Parquet Directly

Learned that DuckDB can query Parquet files directly without first importing them into a separate database server.

The practical model is:

Parquet files

-> DuckDB

-> SQL

The project therefore does not need PostgreSQL or another analytical server for Sprint 9.

Clarified the roles:

Parquet = where the analytical data lives

DuckDB = SQL query engine over the files

View = a reusable semantic layer over the data

Partition Discovery

Learned that the Bronze layout uses Hive-style date partitions:

event_date=2026-01-01

event_date=2026-01-02

DuckDB can discover the partition value from the directory structure and expose event_date as part of the queryable dataset.

Partition Pruning

Learned that when a query filters on the partition key, for example:

WHERE event_date = DATE '2026-01-02'

DuckDB can avoid reading unrelated date partitions.

Clarified that Parquet partitioning is different from Kafka partitioning.

Kafka partitions organize records inside a Kafka topic and affect ordering / consumer parallelism.

Parquet partitions organize stored analytical files and allow selective file scanning.

Order Lifecycle Reconstruction

Learned the difference between event-oriented data and entity-oriented analytical data.

Curated events answer:

what happened?

The lifecycle view answers:

what is the reconstructed story of one order?

Built one logical row per order with lifecycle timestamps such as:

created_at

paid_at

cancelled_at

shipped_at

Learned conditional aggregation using SQL FILTER clauses.

Learned why MIN(occurred_at) is used to select the first observed lifecycle timestamp for a stage while separate event counters preserve anomaly visibility.

Added lifecycle-stage counters:

created_event_count

payment_event_count

cancelled_event_count

shipped_event_count

The timestamps answer:

when did the stage happen?

The counters answer:

how many times did the stage happen?

This prevents duplicate business-stage anomalies from being silently hidden by aggregation.

Meaningful Business Metrics

Built order-level analytics over order_lifecycle instead of directly over duplicate-prone Bronze rows.

Implemented metrics including:

total orders

paid orders

cancelled orders

shipped orders

payment completion rate

cancellation rate

average creation-to-payment latency in seconds

average creation-to-shipment latency in seconds

Learned why entity-level analytics should operate on reconstructed orders rather than counting event rows directly.

Learned NULL-aware lifecycle logic:

paid_at IS NOT NULL -> payment happened

cancelled_at IS NOT NULL -> cancellation happened

shipped_at IS NOT NULL -> shipment happened

Learned safe rate calculation using a floating-point cast and NULLIF to avoid division-by-zero problems on an empty dataset.

Window Functions on Events

Learned the main conceptual difference between GROUP BY and a window function.

GROUP BY collapses multiple rows into aggregated rows.

A window function computes information across related rows while preserving the individual rows.

Implemented ROW_NUMBER() over each order lifecycle to assign an event_position.

The sequence is partitioned by order_id and ordered primarily by occurred_at, with ingestion and Kafka metadata as deterministic tie breakers.

Example:

order_created -> event_position 1

payment_completed -> event_position 2

order_shipped -> event_position 3

Anomaly Detection

Built anomaly queries to identify invalid or suspicious lifecycle sequences rather than automatically rewriting or deleting the source data.

Implemented detection for cases including:

first event is not order_created

shipment without a prior payment

shipment after cancellation

Clarified the data-quality model:

Bronze = what was actually persisted

Curated = one logical event per event_id

Anomaly query = which logical event sequences look suspicious or invalid

The system currently identifies and exposes anomalies; it does not automatically repair them.

Version-Controlled SQL Added

Created:

sql/order_lifecycle.sql

Purpose:

Reconstruct one analytical lifecycle row per order from curated_order_events.

Created:

sql/order_metrics.sql

Purpose:

Expose order counts, business rates, and lifecycle latency metrics.

Created:

sql/order_event_sequence.sql

Purpose:

Use ROW_NUMBER() to assign a deterministic event position inside each order lifecycle.

Created:

sql/order_anomalies.sql

Purpose:

Expose suspicious lifecycle sequences as explicit anomaly types.

Created:

sql/demo_queries.sql

Purpose:

Document and demonstrate the main analytical capabilities of Sprint 9 without adding a dashboard or separate UI layer.

Demo Queries

The demo SQL now covers:

raw records vs unique logical events

unique events by event type

order lifecycle status counts

payment completion rate

cancellation rate

creation-to-payment latency

creation-to-shipment latency

lifecycle anomalies

partition-filtered analytics by event_date

Clarified that the SQL demo is the analytical engine / demonstration layer for Sprint 9.

An optional interactive menu or CLI could be considered later during final project polish if it meaningfully improves portfolio presentation, but it is not part of the Sprint 9 Definition of Done and should not turn the project into another CLI-focused project.

Analytics Tests Added

Created tests/test_analytics.py.

Known-Answer Lifecycle Test

Generated a deterministic dataset using:

seed=17

event_count=10

The known lifecycle structure is:

Order 1: created -> cancelled

Order 2: created -> paid -> shipped

Order 3: created -> paid -> shipped

Order 4: created -> cancelled

Verified order_lifecycle reconstructs exactly four orders with the expected lifecycle timestamps and stage counts.

Verification result after lifecycle reconstruction:

28 passed

Known-Answer Metrics Verification

Using the same deterministic dataset, verified the expected business results:

total_orders = 4

paid_orders = 2

cancelled_orders = 2

shipped_orders = 2

payment_completion_rate = 0.5

cancellation_rate = 0.5

avg_creation_to_payment_seconds = 1.0

avg_creation_to_shipment_seconds = 2.0

The metrics verification was added to the existing lifecycle test, so the total test-function count remained unchanged at that step.

Anomaly Verification

Verified that the valid deterministic seed dataset produces zero lifecycle anomalies.

Added a separate known-answer anomaly test containing an intentionally invalid order lifecycle:

order_created

-> order_shipped

with no prior payment_completed event.

Verified the query returns exactly:

shipment_without_prior_payment

Verification result after the anomaly test:

29 passed

Mixed Parquet Partition Verification

Added a test that generates events across two event dates and publishes them into two Bronze partition directories:

event_date=2026-01-01

event_date=2026-01-02

Verified that DuckDB reads both date partitions as one analytical dataset.

Verified the total curated row count across both partitions.

Verified that filtering by:

WHERE event_date = DATE '2026-01-02'

returns only the expected rows for the second date.

This satisfies the Sprint 9 mixed Parquet files / partitions verification requirement without adding unnecessary performance benchmarking.

Verification result after the mixed-partition test:

30 passed

Fresh Regenerated Data / Demo Verification

Added a final test that starts from a fresh tmp_path dataset rather than relying on existing repository data.

The test performs the full analytical build sequence:

deterministic event generation

-> fresh Parquet publication

-> Bronze / Curated views

-> order lifecycle view

-> order metrics view

-> event sequence view

-> anomaly view

-> demo_queries.sql execution

Verified that all demo queries execute successfully on regenerated data.

This proves the analytics demo does not accidentally depend on stale manually-created Parquet files from previous runs.

Final Verification

Ran:

PYTHONPATH=src python -m pytest -q

Final result:

31 passed

Sprint 9 Definition of Done Verification

At least five meaningful analytics exist.

Satisfied.

The project now exposes more than the minimum target, including:

raw vs unique event counts

events by type

total orders

paid orders

cancelled orders

shipped orders

payment completion rate

cancellation rate

creation-to-payment latency

creation-to-shipment latency

anomaly detection

No new database server is required.

Satisfied.

DuckDB queries the Parquet-based analytical data directly.

No PostgreSQL, warehouse server, BI service, or new database infrastructure was introduced.

Queries are documented in the demo.

Satisfied.

sql/demo_queries.sql documents the main analytical capabilities.

Required Verification Coverage

Deterministic seed dataset:

Satisfied with seed=17 known-answer analytics.

Known-answer analytics tests:

Satisfied for lifecycle reconstruction, metrics, and anomaly detection.

Mixed Parquet files / partitions:

Satisfied with the two-date partition test.

Queries operate on fresh regenerated data:

Satisfied with the final tmp_path demo execution test.

Scope Discipline

Did not add a dashboard.

Did not add a BI platform.

Did not add a new database server.

Did not build a complex dimensional warehouse.

Did not add Spark.

Did not add dbt.

Did not add Airflow.

Did not add S3 or cloud storage.

Did not add Iceberg or Delta Lake.

Did not add optimization or benchmarking work that was not required by the Sprint 9 Definition of Done.

Did not turn the sprint into a CLI / UI project.

Learning Summary

Sprint 9 turns the platform from a system that only transports and stores events into a system that exposes useful analytical information.

The simple analytical model is now:

Producer

-> Kafka

-> Consumer

-> Parquet / Bronze

-> DuckDB / Curated deduplication

-> Order Lifecycle

-> Metrics / Event Sequence / Anomalies

The main mental models are:

Bronze

= faithful persisted event occurrences and allowed duplicates

Curated

= one logical event per event_id

Order Lifecycle

= one reconstructed row per order_id

Metrics

= business meaning derived from reconstructed orders

Event Sequence

= ordered event positions inside one order without collapsing the individual event rows

Anomaly Query

= explicit detection of lifecycle behavior that does not match the expected business sequence

Partitioning

= how Parquet data is organized physically on disk

Partition pruning

= avoiding unrelated partitions when the query filters by the partition key

The major analytical lesson is:

event storage and business analytics are not the same representation.

The event stream preserves what happened over time.

The analytical layer reconstructs those events into useful entity-level information without destroying the underlying event history.

Sprint Result

Sprint 9 — DuckDB Analytics is COMPLETE and VERIFIED.

The full project test suite currently passes with:

31 passed

using:

PYTHONPATH=src python -m pytest -q

Current Project Status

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

Next Session

Update PROJECT_STATE.md so Sprint 9 is officially recorded as COMPLETE AND VERIFIED and the current step advances to Sprint 10.

Then begin Sprint 10 — Schema Evolution only after rereading its exact scope and Definition of Done from PROJECT_MASTER_GUIDE.md.

Sprint 10 expected time from the Master Guide:

2–4 hours

Sprint 10 objective:

Demonstrate that the event contract is not frozen forever.

Start Sprint 10 with concepts before implementation:

backward compatibility

additive change

breaking change

version-aware validation

normalization across versions

Then review and choose one small justified v2 before implementing it.

The Master Guide example is an optional sales_channel field on order_created, but the exact v2 change must be reviewed before implementation rather than added mechanically.

The producer should eventually be able to emit both v1 and v2.

The consumer should support both versions, normalize them into one stable sink schema, and send unsupported future versions to the DLQ.

Required Sprint 10 verification will include:

mixed v1/v2 stream

v1 still works

v2 field is preserved

unsupported version goes to DLQ

Do not add Schema Registry by default.

Do not invent many artificial schema versions.

Do not create a schema version solely to check a box.
2026-08-26 — Sprint 10 — Schema Evolution

Session Goal

Continue Project 4 from the verified Sprint 9 state and implement the technical scope of Sprint 10 — Schema Evolution according to PROJECT_MASTER_GUIDE.md, while preserving existing behavior and avoiding unnecessary infrastructure such as Schema Registry.

Repository Review Before Implementation

Inspected the uploaded full repository ZIP before making changes.

Read PROJECT_MASTER_GUIDE.md in full.

Read LEARNING_PROFILE.md in full.

Read PROJECT_STATE.md in full.

Read DAILY_REPORT.md in full.

Reviewed the relevant implementation and tests, especially:

src/contracts/events.py

src/producer/generator.py

src/producer/app.py

src/consumer/app.py

src/consumer/batch.py

src/storage/parquet_sink.py

src/curated/dedup.py

all SQL files

all existing tests

pyproject.toml

docker-compose.yml

Confirmed the starting project status:

Sprint 0 through Sprint 9 were COMPLETE AND VERIFIED.

Confirmed the existing delivery model remained:

at-least-once ingestion



downstream deduplication

and not exactly-once.

Sprint 10 Scope Confirmed from the Master Guide

The Sprint 10 objective is to demonstrate that the event contract is not frozen forever.

The required learning scope is:

backward compatibility

additive change

breaking change

version-aware validation

normalization across versions

The intended system behavior is:

v1 events



v2 events

-> version-aware validation

-> normalization

-> stable downstream schema

The producer must be able to emit supported versions.

The consumer must accept supported versions and reject unsupported future versions through the existing DLQ flow.

Required verification includes:

mixed v1/v2 stream

v1 still works

v2 field is preserved

unsupported future version goes to DLQ

The Master Guide does not require Schema Registry implementation for this sprint.

Schema Evolution Concepts Learned

Clarified the mental model:

event_type

= what happened

schema_version

= which contract must be used to understand the event

normalization

= how different supported event versions are converted into one stable downstream representation

Clarified backward compatibility:

a newer version of the system must still be able to consume supported historical events created under an older contract.

Clarified additive changes:

an additive change introduces new information without changing the meaning or type of existing fields.

Clarified breaking changes:

examples include removing a field that consumers depend on, changing the meaning of an existing field, or changing an existing field to an incompatible type.

Chosen v2 Change

Chose a small justified additive change only for order_created.

Added an optional v2 payload field:

sales_channel

Example values used by the generator:

web

mobile_app

partner

No artificial v2 variants were created for payment_completed, order_cancelled, or order_shipped because their contracts did not change.

Version-Aware Contracts

Updated src/contracts/events.py.

Introduced a common EventEnvelopeBase for fields shared across versions.

Kept the v1 envelope contract strict with:

schema_version = Literal[1]

Added a v2 envelope contract with:

schema_version = Literal[2]

Added OrderCreatedPayloadV2 as an additive extension of the existing OrderCreatedPayload.

Added OrderCreatedEventV2.

Separated the event union into versioned branches:

V1_EVENT

V2_EVENT

Then created a top-level EVENT union discriminated first by:

schema_version

and then by:

event_type

This changed the validation mental model from:

event_type -> model where schema_version must always equal 1

to:

schema_version -> supported version contract -> event_type -> concrete model

Unsupported future versions continue to produce a Pydantic ValidationError.

Contract Verification

Updated tests/test_event_contracts.py.

Verified that order_created v1 remains valid.

Verified that order_created v2 is accepted.

Verified that Pydantic returns OrderCreatedEventV2 for schema_version=2.

Verified that sales_channel is preserved through validation.

Moved the unsupported-version verification from schema_version=2 to schema_version=3 because version 2 is now intentionally supported.

Focused contract test result:

12 passed

Stable Downstream Normalization

Updated src/storage/parquet_sink.py.

Extended PARQUET_SCHEMA with:

sales_channel

The stable downstream representation now includes sales_channel for all rows.

For order_created v1:

sales_channel = NULL

For order_created v2:

sales_channel = the value supplied in the event

Updated normalize_event() so both OrderCreatedEvent and OrderCreatedEventV2 normalize into the same row shape.

The rest of the downstream pipeline therefore does not need version checks spread throughout analytics code.

Added focused Parquet verification proving that:

v1 and v2 normalize into the same schema

v1 produces sales_channel = NULL

v2 preserves sales_channel

sales_channel is physically written to the Parquet output

Import Identity Issue Found During Verification

The first normalization test failed because the test imported OrderCreatedEventV2 through:

src.contracts.events

while production code imported the same source file through:

contracts.events

Python treated these as two different module identities and therefore two different class identities.

As a result:

isinstance(event, OrderCreatedEventV2)

returned False even though the class definitions were textually identical.

The issue was fixed by using the same project import style consistently:

from contracts.events import ...

This preserved the production code and corrected the test import.

After the fix, the focused contract + Parquet tests passed.

Historical Parquet Compatibility

Identified an important schema-evolution risk before implementation:

new Parquet files contain sales_channel

while historical Parquet files written before Sprint 10 do not contain that column at all.

The Sprint 10 Definition of Done requires historical Parquet data to remain usable without deletion.

Updated src/curated/dedup.py so DuckDB reads the Bronze Parquet dataset using:

union_by_name = true

This allows DuckDB to combine historical and newer Parquet files by column name.

For a historical file where sales_channel does not exist, DuckDB exposes:

sales_channel = NULL

No historical Parquet deletion or rewrite is required.

Added a focused test that deliberately writes:

one historical Parquet file whose schema does not contain sales_channel



one newer Parquet file whose schema does contain sales_channel

Then verified that both are read together successfully through the curated layer.

This satisfies the technical historical-data compatibility requirement without deleting data.

Version-Aware Producer

Updated src/producer/generator.py.

Added:

order_created_version

with supported values:

1

2

and default:

1

The default preserves all previous generator behavior unless version 2 is explicitly requested.

For order_created_version=1, the generator creates the original OrderCreatedEvent.

For order_created_version=2, the generator creates OrderCreatedEventV2 and deterministically chooses a sales_channel through the seeded Random instance.

Unsupported generator versions are rejected with ValueError.

Important design decision:

Only order_created moved to v2 because only its contract changed.

A valid lifecycle may therefore contain:

order_created schema_version=2

followed by payment_completed schema_version=1

followed by order_shipped schema_version=1

Schema versioning is treated as event-contract versioning, not a single global application version.

Updated src/producer/app.py.

Added a producer CLI option:

--order-created-version

Supported values:

1

2

Default remains 1.

This allows the real producer path to intentionally emit either supported order_created contract version without breaking old invocations.

Added generator verification proving:

v2 order_created events can be generated

sales_channel contains one of the supported generated values

unsupported requested versions are rejected

Existing producer tests continued to pass.

Consumer Behavior

Inspected src/consumer/app.py and determined that no new production-code version routing was required.

The consumer already validates incoming Kafka values through the shared event_adapter.

Because event_adapter is now version-aware, the existing consumer flow automatically becomes:

supported v1 -> accepted

supported v2 -> accepted

unsupported future version -> ValidationError

The existing Sprint 6 ValidationError path already performs:

ValidationError

-> build DLQ record

-> publish to orders.events.dlq.v1

-> wait for confirmed DLQ delivery

-> commit the source Kafka message

Therefore no duplicate schema-version branching was added to the consumer.

Consumer Schema-Evolution Tests

Created tests/test_consumer_schema_evolution.py.

Used focused fake Kafka Consumer/Producer objects rather than starting a real broker because the required behavior can be proven deterministically through unit/integration-style tests against the real consumer loop.

Mixed v1/v2 Stream Test

Generated one v1 order_created event and one v2 order_created event.

Passed both through the real consumer processing path.

Verified both events were accepted.

Verified both reached the normalized batch.

Verified:

v1 sales_channel = NULL

v2 sales_channel is preserved

Verified the batch commit advances beyond both source offsets.

Unsupported Future Version DLQ Test

Created an otherwise valid order_created event and changed:

schema_version = 3

Verified the unsupported version did not reach Parquet publication.

Verified it was published to:

orders.events.dlq.v1

Verified the DLQ record contains the original unsupported schema_version and source Kafka metadata.

Verified the source Kafka message is committed only after the fake DLQ producer confirms delivery.

This reuses and proves the existing Sprint 6 DLQ semantics rather than creating a new schema-specific error pipeline.

Verification Strategy

Did not repeat old Sprint 0–9 Kafka experiments.

Used focused automated tests wherever they fully proved the Sprint 10 Definition of Done behavior.

After the focused Sprint 10 tests passed, the full project test suite was run and reported green.

The exact final total test count was not captured in the conversation output, so this report intentionally records the verified green full-suite result without inventing a count.

Sprint 10 Technical Verification

The following technical behavior is now verified:

v1 contract still works

v2 contract works

validation is version-aware

v2 sales_channel survives validation

v1 normalizes sales_channel to NULL

v2 preserves sales_channel through normalization and Parquet

historical Parquet without sales_channel remains readable

new Parquet with sales_channel is readable together with historical files

Producer can intentionally emit order_created v1 or v2

mixed v1/v2 consumer processing works

unsupported future version is rejected

unsupported future version goes through the existing DLQ flow

source Kafka offset is committed after confirmed DLQ delivery

full project test suite remains green

Schema Registry Decision

Schema Registry was intentionally not added.

For the current project, versioned Pydantic contracts plus automated tests are sufficient because the system is small, controlled from one Python codebase, and has a limited number of producers and consumers.

Schema Registry would become more justified in a larger system with conditions such as:

many independently deployed producers and consumers

multiple teams owning event contracts

multiple implementation languages

frequent schema evolution

need for centralized compatibility enforcement

need for centralized schema discovery or governance

The key lesson is:

schema_version=2 does not automatically imply that a Schema Registry is necessary.

Scope Discipline

Did not add Schema Registry.

Did not add exactly-once semantics.

Did not add Kafka transactions.

Did not add S3.

Did not add Iceberg or Delta Lake.

Did not add Spark.

Did not add dbt.

Did not add Airflow.

Did not add Kubernetes.

Did not add cloud services.

Did not add optimization or benchmarking work.

Did not introduce unnecessary abstractions or refactors.

Documentation Decision

The Master Guide Sprint 10 Definition of Done includes explicit documentation of compatibility behavior.

The learner decided to defer the full compatibility/project documentation to the final documentation sprint, where the entire project will be explained cohesively rather than creating a separate Sprint 10 documentation artifact now.

Because this documentation requirement is intentionally deferred, Sprint 10 should not yet be recorded as fully COMPLETE AND VERIFIED against every literal Master Guide Definition of Done item.

Current Sprint Result

Sprint 10 — Schema Evolution is IMPLEMENTATION COMPLETE and TECHNICALLY VERIFIED.

The implementation and required runtime behavior are complete and the full test suite is green.

One Definition of Done documentation item remains intentionally deferred to the final documentation sprint:

compatibility behavior documentation

Therefore the accurate status is:

Sprint 10 — IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED

Full Master Guide DoD completion is pending final documentation.

Current Project Status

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

Documentation DoD deferred to final documentation sprint

Next Session

Update PROJECT_STATE.md to record the Sprint 10 implementation accurately without falsely marking the deferred documentation requirement complete.

Then reread PROJECT_MASTER_GUIDE.md and begin only the next planned sprint according to its exact scope and Definition of Done.

Do not recreate the deferred Sprint 10 compatibility document unless the final documentation sprint or updated Master Guide requires it at that point.

Preserve the current technical decisions:

version-aware Pydantic contracts

order_created v1 + v2 only where justified

stable downstream schema through normalization

historical Parquet compatibility through DuckDB union_by_name

unsupported future versions through the existing DLQ path

no Schema Registry by default

2026-08-27 — Roadmap Extension Planning

Session Goal

Decide whether the project should use several newly available days for additional high-value Data Engineering work, then update the durable project planning so every future conversation follows one consistent roadmap.

Planning Decision

The project was intentionally extended by three implementation sprints before the final documentation / portfolio sprint.

The added sprints were chosen because they deepen the existing architecture instead of adding unrelated technology logos:

Sprint 12 — Replay and Backfill

Sprint 13 — Data Quality

Sprint 14 — Local Analytics Dashboard

The original final documentation / portfolio sprint was moved from Sprint 12 to:

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation

Sprint 11 remains unchanged and is still the immediate next sprint.

Updated Roadmap

Sprint 0 — Scope Freeze, Decisions, and Bootstrap — COMPLETE AND VERIFIED

Sprint 1 — Kafka Fundamentals and Local Broker — COMPLETE AND VERIFIED

Sprint 2 — Versioned Event Contracts — COMPLETE AND VERIFIED

Sprint 3 — Realistic Deterministic Producer — COMPLETE AND VERIFIED

Sprint 4 — Partitions, Keys, and Consumer Groups — COMPLETE AND VERIFIED

Sprint 5 — Manual Offsets and At-Least-Once Semantics — COMPLETE AND VERIFIED

Sprint 6 — Validation Failures and DLQ — COMPLETE AND VERIFIED

Sprint 7 — Micro-Batched Parquet Sink — COMPLETE AND VERIFIED

Sprint 8 — Replay, Duplicate Delivery, and Deduplication — COMPLETE AND VERIFIED

Sprint 9 — DuckDB Analytics — COMPLETE AND VERIFIED

Sprint 10 — Schema Evolution — IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED

Sprint 11 — Observability, Tests, CI, and Portability — NOT STARTED

Sprint 12 — Replay and Backfill — NOT STARTED

Sprint 13 — Data Quality — NOT STARTED

Sprint 14 — Local Analytics Dashboard — NOT STARTED

Sprint 15 — Portfolio Finish, Demo, and Interview Preparation — NOT STARTED

Sprint 10 Documentation Deferral Updated

Sprint 10 still has one literal Master Guide Definition of Done item intentionally deferred:

full compatibility-behavior documentation

Before the roadmap extension, this was described as deferred to the original final Sprint 12.

After the roadmap change, the authoritative destination is now:

Sprint 15

Sprint 10 must therefore remain:

IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED

and must not be labeled fully COMPLETE AND VERIFIED until the deferred compatibility documentation is completed in Sprint 15.

README / Final Documentation Timing Updated

README.md and the comprehensive project documentation remain intentionally deferred until the complete system exists.

The final documentation target is now Sprint 15 rather than Sprint 12.

Older Daily Report entries that mention Sprint 12 as the final documentation sprint are historical records of the plan that existed at that time. This 2026-08-27 planning decision supersedes those references for all future work.

Master Guide Updated

PROJECT_MASTER_GUIDE.md was updated in full so the project North Star now reflects the extended roadmap.

The updated guide now includes:

the full Sprint 0–15 plan

the three new implementation sprints

the final documentation sprint renumbered to Sprint 15

updated architecture / data-flow framing

updated test strategy

updated Project-Level Definition of Done

updated interview questions

updated portfolio story

updated documentation timing

updated dashboard scope

updated replay/backfill and data-quality expectations

The overall planned effort was recalibrated in the Master Guide to approximately:

50–85 hours total

with a planning target around:

65–70 hours

This is not a requirement to consume the maximum time. The stop rule remains: finish once the learning and portfolio goals are satisfied rather than extending the project indefinitely.

Project State Updated

PROJECT_STATE.md was updated in full to match the new Master Guide.

It now records:

Sprint 11 through Sprint 15 explicitly

Sprint 12 as Replay and Backfill

Sprint 13 as Data Quality

Sprint 14 as Local Analytics Dashboard

Sprint 15 as the final Portfolio Finish / Demo / Interview Preparation sprint

Sprint 10 compatibility documentation deferred to Sprint 15

README / final documentation deferred to Sprint 15

current step = begin Sprint 11

No implementation sprint was started during this planning update.

Sprint 12 — Replay and Backfill — Planned Scope

Expected time:

3–5 hours

Objective:

Demonstrate that downstream analytical state can be rebuilt from already-captured Bronze Parquet data without regenerating source events and without requiring Kafka replay by default.

Core learning:

replay vs backfill vs reprocessing

Bronze as a durable downstream source of truth

idempotent rebuilds

bounded / selective backfills

separation between ingestion and downstream processing

deterministic reprocessing

Planned implementation direction:

Build one small offline replay/backfill path starting from existing Bronze Parquet.

Reuse the existing Curated / SQL transformation logic instead of creating a second competing implementation.

Support a full downstream rebuild and, only if it stays simple and useful, a bounded rebuild by event_date or another existing natural partition boundary.

Important invariants:

Bronze remains immutable source data.

No source-event regeneration is required.

Kafka is not required for the offline backfill path itself.

Repeated execution must not accumulate accidental duplicate derived state.

A failed backfill must not corrupt trusted Bronze data.

Required verification will include:

rebuild using existing Bronze with Kafka stopped or unused

repeated run produces the same logical downstream result

Bronze files remain unchanged

known-answer analytics match the source data

bounded-scope behavior if bounded backfill is implemented

Sprint 12 should not introduce Airflow, Spark, distributed backfill orchestration, new object storage, or a second transformation framework.

Sprint 13 — Data Quality — Planned Scope

Expected time:

3–5 hours

Objective:

Add explicit dataset-level quality checks beyond per-event Pydantic contract validation.

Core learning:

contract validation vs data quality

row-level vs dataset-level checks

business invariants

layer-specific expectations

quality thresholds

PASS / WARN / FAIL style reporting where useful

Planned implementation direction:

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

The quality model must remain layer-aware:

Bronze may legitimately contain duplicate occurrences under at-least-once ingestion.

Curated should not contain duplicate logical event_id values.

The output should be a concise structured quality report containing:

check name

status

observed value or count

expected rule / threshold

useful failure detail

Required verification will include:

a deterministic clean dataset passes expected checks

a deliberately bad deterministic dataset triggers specific named checks

tests assert the exact failed rule

Bronze-vs-Curated duplicate expectations are verified correctly

the report is understandable without reading implementation code

Sprint 13 should not add Great Expectations, Soda / hosted quality services, ML anomaly detection, a production alerting platform, or arbitrary dozens of checks by default.

Sprint 14 — Local Analytics Dashboard — Planned Scope

Expected time:

4–6 hours

Objective:

Expose the existing analytical data product through a simple local interface so a user can inspect the platform without manually writing or executing SQL for every question.

Core learning:

analytical serving layer

separation between query/business logic and presentation

practical local application state and filters

turning engineering outputs into a usable data product

Planned implementation direction:

Build one lightweight zero-cost local dashboard.

A simple Python-local tool such as Streamlit may be used only after current compatibility is verified when Sprint 14 begins.

The dashboard must consume the existing DuckDB views / version-controlled SQL rather than recreating analytical formulas in UI code.

Minimum useful capabilities:

headline order / lifecycle metrics

payment and cancellation rates

duplicate metrics

anomaly visibility

schema-version visibility

data-quality summary from Sprint 13

date / event_date filtering where useful

Tables and a small number of useful charts are acceptable, but correctness and clarity are more important than visual polish.

The dashboard is not required to provide WebSocket-style live streaming. Fresh data may appear after a normal refresh or rerun, and the dashboard must not be marketed as real-time unless that behavior is explicitly implemented and verified.

Required verification will include:

query/data-loading helpers tested against deterministic known-answer data

existing SQL / DuckDB remains the source of metric definitions

fresh regenerated local data is reflected correctly

a documented local launch command

no cloud account, paid service, or secret

a simple manual UI smoke check, with browser automation optional rather than required

Sprint 14 should not become a frontend project. Do not add cloud deployment, authentication, a production web backend, a BI platform, a custom frontend framework, or real-time push infrastructure.

Sprint 15 — Final Documentation / Portfolio Scope

Sprint 15 remains the final project sprint.

It now consolidates the complete working system into a portfolio artifact and includes the documentation intentionally deferred from earlier sprints.

It must include, among other final-project work:

README matching the real implementation

architecture and data-flow diagrams

quickstart / clean-clone instructions

failure semantics

schema evolution / compatibility documentation deferred from Sprint 10

replay/backfill behavior

data-quality rules and interpretation

local dashboard usage

design decisions and tradeoffs

limitations

what would change in production

demo guide

interview preparation

The final demo should be able to demonstrate the complete system, including:

Kafka producer and partitions

consumer-group behavior

poison event to DLQ

crash / replay

raw duplicates and Curated deduplication

mixed schema versions

DuckDB analytics

offline replay/backfill from existing Bronze

data-quality report

local analytics dashboard

Planning Rationale

The three added sprints were preferred over adding large unrelated technologies because they extend the architecture that already exists.

The project progression is now:

Kafka / Contracts

-> Reliable Ingestion

-> Bronze Parquet

-> Curated Deduplication

-> DuckDB Analytics

-> Schema Evolution

-> Observability / Tests / Portability

-> Replay / Backfill

-> Data Quality

-> Local Analytical Serving

-> Final Documentation / Portfolio

This adds practical recovery, trust, and usability while keeping the project focused on Data Engineering rather than technology collection.

Scope Discipline Preserved

The project remains ZERO COST.

The roadmap extension does not justify adding by default:

Schema Registry

exactly-once / Kafka transactions

S3 / paid cloud storage

Iceberg / Delta Lake

Spark

dbt

Airflow

Kubernetes

Prometheus / Grafana

hosted BI

paid services

new infrastructure simply for portfolio logos

Technology additions must still pass the project Technology Gate and solve a concrete current problem.

Current Project Status After Planning Update

Sprint 0–9 are fully COMPLETE AND VERIFIED.

Sprint 10 is IMPLEMENTATION COMPLETE / TECHNICALLY VERIFIED, with full compatibility documentation deferred to Sprint 15.

Sprint 11–15 have not started.

Current Step

Begin Sprint 11 — Observability, Tests, CI, and Portability.

Next Session

Before changing code:

inspect the actual updated repository / ZIP

read PROJECT_MASTER_GUIDE.md in full

read LEARNING_PROFILE.md in full

read PROJECT_STATE.md in full

read DAILY_REPORT.md in full

Then read the exact Sprint 11 scope and Definition of Done from the updated Master Guide.

Do not jump directly to Sprint 12–14 because they were newly added.

Do not repeat Sprint 0–10 experiments unless repository inspection reveals a real regression or a Sprint Definition of Done gap.

Sprint 11 remains the only next implementation step.