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

