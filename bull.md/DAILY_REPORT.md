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