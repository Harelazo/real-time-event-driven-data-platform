Project 4 — Real-Time Event-Driven Data Platform

Master project guide / handoff for all future ChatGPT conversations

This file is the project's working North Star. Every future conversation that helps build this project should read this file and inspect the current repository state before proposing implementation work.

Important: this guide is authoritative enough to prevent scope drift, but it is not a religion. If a decision written here stops serving the learning, portfolio, interview, or completion goals of the project, the assistant must raise a red flag and explain why. Do not keep a weak decision only because it appears in this document, and do not change a sound decision merely because another approach also exists.

0. Executive Summary

Project name

Project 4 — Real-Time Event-Driven E-commerce Data Platform

Primary goal

Build a compact but technically correct event-driven data platform that teaches the engineering concepts missing from Project 3.

The project should demonstrate a different Data Engineering paradigm from the previous batch warehouse project:

Project 3
Batch API ingestion
    ↓
Transform / Validate
    ↓
PostgreSQL staging
    ↓
Dimensional warehouse
    ↓
SQL analytics

Project 4 should demonstrate:

Event Producer
    ↓
Kafka
    ↓
Consumer + Validation
    ├── invalid / unsupported → DLQ
    ↓
Reliable processing
    ↓
Micro-batched Parquet
    ↓
DuckDB curated / analytical layer

Core learning themes

Event-driven architecture

Message brokers / distributed event logs

Kafka topics, records, partitions, keys, offsets, and consumer groups

Ordering guarantees and their limits

At-most-once vs at-least-once delivery

Manual offset management

Replay after failure

Duplicate delivery and logical duplicate events

Idempotency / deduplication strategy

Data contracts

Schema versioning and schema evolution

Dead Letter Queues

Micro-batching

Parquet

Partitioned analytical storage

DuckDB query-on-files

Observability

Failure testing

Engineering tradeoffs

Planned effort

Expected total: approximately 40–70 hours

Planning target: approximately 50–55 hours

This is not a requirement to fill 70 hours. If the project reaches its learning and portfolio goals earlier, stop. A finished, understood project is more valuable than endless polish.

Hard constraint

ZERO COST

The core project must not require:

Paid cloud infrastructure

A credit card

Paid SaaS

Paid APIs

Infrastructure with realistic accidental billing risk

Prefer local open-source components in Docker where appropriate.

1. Why This Project Exists

Project 4 is not another generic portfolio repository.

Its job is to complement Project 3 and broaden the student's engineering range.

Project 3 already proves substantial competence in:

Python application structure

SQL

PostgreSQL

Relational database design

Dimensional modeling

Batch ingestion

ETL / ELT concepts

Incremental loading

Watermarks

Provider corrections

Idempotent database upserts

Retries and exponential backoff

Failure isolation

Structured logging

Pipeline state

Pipeline run history

pytest

Database/integration tests

GitHub Actions / CI basics

Docker

Docker Compose

Local scheduling

Environment configuration

Documentation

Architecture diagrams

Therefore Project 4 should not spend most of its learning budget proving those same things again.

They may still be used when useful, but they are no longer the main learning objective.

2. What Project 4 Must Not Become

The following directions are considered redundant or low-ROI by default.

Do not build another version of:

REST API
    ↓
Python
    ↓
Validation
    ↓
PostgreSQL
    ↓
Star schema
    ↓
SQL analytics

with only a different business domain.

Changing:

financial market API

to:

weather API

does not create enough new engineering value.

These are not primary Project 4 goals

Another incremental polling pipeline

Another watermark implementation as the headline feature

Another small star schema

Another PostgreSQL warehouse

Another CLI-focused project

Docker as the "new technology"

GitHub Actions as the "new technology"

More retries just to say there are retries

Those concepts are allowed where useful, but Project 4 must earn its place in the portfolio through new engineering dimensions.

3. Future-Proofing and the 2028 Job Timeline

The student expects to apply for Data Engineering / Data-related student positions around 2028.

Therefore:

Do not optimize this project for the buzzwords of one specific 2026 job posting.

The purpose is not:

"Become a Kafka specialist because Kafka is currently listed in job descriptions."

The purpose is:

Learn durable event-driven and reliable data-processing concepts using Kafka as the implementation vehicle.

If a future company uses Kafka, Redpanda, Pulsar, Kinesis, or another event platform, the transferable concepts should remain useful:

events

ordering

partitioning

consumer coordination

offsets/checkpoints

replay

delivery guarantees

failure recovery

duplicates

schema evolution

Future market calibration

Closer to the actual 2028 job search, the portfolio should be recalibrated against the then-current market.

Do not assume this project's exact stack should remain unchanged forever.

A future Project 5 may reasonably focus on:

Spark

Lakehouse concepts

Iceberg

Large-scale distributed processing

Workflow orchestration

Analytics engineering

A later project may also move toward Data/AI Engineering if the market and the student's interests justify it.

Project 4 should stay focused.

4. North Star

At every meaningful decision, ask:

Does this teach a useful engineering skill or materially improve the portfolio and the ability to explain engineering decisions in an interview?

If the answer is no, it probably does not belong in the project.

A second question:

Is this more valuable than finishing Project 4 and learning a new dimension in Project 5?

If not, stop adding features.

5. Engineering Philosophy

Prefer

small system
+ correct architecture
+ deep understanding

over:

large system
+ shallow understanding
+ many technology logos

Every important technology must answer

Why is it here?

The student should be able to answer that question in an interview without saying:

"Because ChatGPT told me to use it."

6. Project Domain

The simulated domain is e-commerce order lifecycle events.

The e-commerce domain is intentionally simple.

It exists because it naturally creates:

a stable aggregation/order key

lifecycle ordering requirements

multiple event types

useful analytics

realistic duplicates

realistic invalid events

realistic failure scenarios

intuitive schema evolution examples

The project is not an e-commerce backend.

Do not build:

storefront UI

authentication

real payments

product recommendation systems

inventory microservices

customer-facing APIs

full microservice architecture

unless a later, explicit engineering reason makes one necessary.

7. Core Event Types

Initial event types:

order_created

payment_completed

order_cancelled

order_shipped

Do not add more event types simply to make the repository look larger.

A new event type must create meaningful learning or testing value.

8. Proposed Event Envelope

Exact field definitions may be refined during Sprint 2, but the conceptual envelope should look roughly like:

{
  "event_id": "uuid",
  "event_type": "order_created",
  "schema_version": 1,
  "occurred_at": "2026-08-20T15:42:00Z",
  "order_id": "order-123",
  "payload": {}
}

Important semantics

event_id

Logical identity of a specific event.

This is important for distinguishing:

two deliveries of the same logical event

two genuinely different events

order_id

Kafka record key.

The main reason is to route events for the same order to the same Kafka partition, allowing order-lifecycle ordering to be discussed and demonstrated.

event_type

Defines the business meaning and payload model.

schema_version

Supports explicit contract evolution.

occurred_at

Event time.

Do not confuse it with ingestion time.

The consumer should later add ingestion metadata.

9. Proposed Payloads

These are intentionally small.

Exact names may change if Sprint 2 produces a better model.

order_created

Potential fields:

{
  "customer_id": "customer-42",
  "amount": 219.90,
  "currency": "USD",
  "item_count": 3
}

Possible invariants:

amount > 0

supported currency

required customer/order identifiers

positive item count

payment_completed

Potential fields:

{
  "payment_method": "card",
  "transaction_id": "txn-123"
}

order_cancelled

Potential fields:

{
  "reason": "customer_request"
}

order_shipped

Potential fields:

{
  "carrier": "ExampleCarrier",
  "tracking_id": "track-123"
}

Do not create dozens of domain fields "in case they are useful later."

10. Core Architecture

┌────────────────────────────┐
│ Python Event Producer      │
│ deterministic simulation   │
└──────────────┬─────────────┘
               │
               ▼
┌────────────────────────────┐
│ Apache Kafka               │
│ order-events-v1            │
│ multiple partitions        │
└──────────────┬─────────────┘
               │
               ▼
┌────────────────────────────┐
│ Python Consumer Group      │
│ deserialize                │
│ validate contract          │
│ process records            │
└──────────┬─────────┬───────┘
           │         │
     valid │         │ invalid /
           │         │ unsupported
           │         ▼
           │   ┌──────────────────────┐
           │   │ DLQ                  │
           │   │ order-events-dlq-v1  │
           │   └──────────────────────┘
           ▼
┌────────────────────────────┐
│ Micro-batched Parquet Sink │
│ temp file → atomic rename  │
└──────────────┬─────────────┘
               │
               ▼
┌────────────────────────────┐
│ Local Bronze Data          │
│ partitioned by event_date  │
└──────────────┬─────────────┘
               │
               ▼
┌────────────────────────────┐
│ DuckDB                     │
│ curated / deduplicated     │
│ analytics                  │
└────────────────────────────┘

11. Topic Design

Main topic

order-events-v1

Dead Letter Queue topic

order-events-dlq-v1

Partition strategy

Start with one partition while learning Kafka fundamentals.

Later move to three partitions and demonstrate consumer groups.

Record key

order_id

Reason:

Events belonging to one order should route consistently to one partition.

This creates an explicit ordering story.

Important limitation

Kafka ordering is not global across the topic.

Ordering is guaranteed only within a partition under the relevant producer/consumer assumptions.

The student must be able to explain this clearly.

Why one main event topic instead of one topic per event type?

By default, keep the order lifecycle events together so that ordering between:

order_created
payment_completed
order_cancelled
order_shipped

for the same order_id is part of the architecture.

Do not split topics prematurely.

12. Delivery Semantics

This is one of the most important parts of the project.

Default target

At-least-once processing

Do not claim exactly-once.

Consumer offset policy

Disable automatic offset commits.

Use explicit/manual offset management.

Conceptually:

read record
    ↓
process successfully
    ↓
persist durable result
    ↓
commit offset

For invalid records:

read record
    ↓
validation says unrecoverable bad data
    ↓
publish to DLQ successfully
    ↓
commit source offset

Why commit after processing?

If the consumer commits before durable processing and then crashes, the event may be lost from the application's perspective.

Expected duplicate scenario

A key experiment:

Kafka record consumed
    ↓
Parquet write succeeds
    ↓
PROCESS CRASHES
    ↓
offset was not committed
    ↓
consumer restarts
    ↓
Kafka delivers record again

This is not a bug in the learning project.

It is evidence of at-least-once behavior.

The project must demonstrate and document it.

13. Duplicate Strategy

The project must distinguish two cases.

Case A — logical duplicate from the producer/domain

The producer intentionally emits the same logical event_id more than once.

Case B — duplicate delivery caused by replay

The same Kafka event is processed again after a failure before offset commit.

These are related but not identical concepts.

Raw / Bronze principle

The raw/bronze analytical files are allowed to contain duplicate deliveries.

The goal is faithful durable capture.

Curated principle

The DuckDB curated layer should expose one logical event per event_id.

This means the portfolio claim should be:

At-least-once ingestion with explicit downstream deduplication

not:

Exactly-once processing

unless the project later proves exactly-once semantics properly.

14. Dead Letter Queue Semantics

The DLQ is for records that cannot be processed successfully because of non-transient data/contract problems.

Examples:

malformed JSON

missing required fields

unsupported schema_version

invalid payload according to the contract

A DLQ message should preserve enough information to debug and potentially replay the event.

Suggested metadata:

raw payload
validation error
source topic
source partition
source offset
failed_at

Important rule

Do not send every exception to the DLQ.

A transient infrastructure failure is not the same thing as bad data.

For example:

disk write failure

broker connectivity issue

temporary unavailable dependency

should not automatically be classified as poison data.

15. Parquet Storage Design

Goal

Learn:

analytical columnar files

micro-batching

durable processing boundaries

partitioning

small-file tradeoffs

Initial layout

data/
  bronze/
    order_events/
      event_date=2026-08-20/
        batch_<uuid>.parquet
  temp/
  rejected/

rejected/ is optional for local debugging. The official invalid-event path is the DLQ.

Initial partitioning

Partition by:

event_date

only.

Do not initially partition by:

event type

hour

customer

order

Kafka partition

unless measurement later proves a real reason.

Over-partitioning a small portfolio dataset creates unnecessary small files and teaches a bad habit.

Metadata columns added by the consumer

At minimum:

kafka_topic
kafka_partition
kafka_offset
ingested_at
event_date

Optional:

consumer_instance_id

only if it actually improves debugging.

16. Atomic File Publishing

Parquet output should not become visible as a completed batch until writing succeeds.

Conceptually:

buffer records
    ↓
write data/temp/<temporary-name>.parquet
    ↓
close / verify successful write
    ↓
atomic rename
    ↓
data/bronze/.../<final-name>.parquet

Temporary/incomplete files must not be treated as valid analytical data.

17. Micro-Batching

Do not write one Parquet file per Kafka event.

The consumer should buffer records and flush using a small, explainable policy.

Possible policy:

maximum number of records

optionally a small maximum wait time

Do not optimize this prematurely.

The purpose is to learn the tradeoff between:

latency

throughput

file size

number of files

failure boundary

18. DuckDB Analytical Layer

DuckDB is used because it can query Parquet directly and avoids turning Project 4 back into another PostgreSQL warehouse project.

Minimum analytical capabilities

The project should eventually support at least five meaningful analytical questions, such as:

Raw record count vs unique logical event count by event_id

Events per type over time

Number of orders created / paid / cancelled / shipped

Payment completion rate

Cancellation rate

Average / median time from order creation to payment

Average / median time from order creation to shipment

Lifecycle anomalies

Duplicate event analysis

Possible lifecycle anomalies:

payment before creation

shipment without payment, if that becomes an explicit business rule

duplicate logical events

No dashboard requirement

SQL plus a reproducible demo is enough.

Do not spend project time building a dashboard unless there is a specific later reason.

19. Proposed Core Technology Stack

Python

Used for:

event generation

Kafka producer

Kafka consumer

validation

processing

Parquet sink

tests

Why:

The student already knows Python, so the learning focus can stay on new distributed/event/data concepts instead of switching languages.

Apache Kafka

Purpose:

event broker / distributed log

topics

partitions

keys

offsets

consumer groups

replay

delivery semantics

Kafka is the implementation choice, not the project's identity.

Docker Compose

Purpose:

Run Kafka locally and reproducibly.

Docker itself is not a new learning objective because Project 3 already proved it.

Keep the setup small.

Contract library — proposed, not permanently locked

A Python contract/validation library such as Pydantic may be used.

Before implementation:

verify current Python compatibility

verify the currently supported version

decide whether it meaningfully simplifies explicit contracts/versioning

Do not use it only because it is popular.

Parquet

Purpose:

Learn columnar analytical storage, file layout, batch sizing, partitioning, and the small-files tradeoff.

Parquet writer — proposed

A library such as PyArrow may be used.

It is primarily an implementation mechanism, not a major portfolio headline.

DuckDB

Purpose:

Query Parquet directly and build a curated/deduplicated analytical layer without repeating the PostgreSQL warehouse architecture.

pytest

Purpose:

Prove behavior, especially failure semantics.

20. Technologies That Are NOT Included by Default

Do not add these automatically:

Spark

Flink

Airflow

dbt

Redis

MongoDB

PostgreSQL

ClickHouse

MinIO

Schema Registry

Prometheus

Grafana

Kubernetes

cloud infrastructure

This does not mean they are bad tools.

It means Project 4 must justify them before paying their complexity cost.

21. Why Certain Technologies Are Excluded

Spark / Flink

Project 4 is not primarily a distributed compute project.

Spark/lakehouse concepts are strong candidates for a later Project 5.

Airflow

A long-running streaming consumer does not require Airflow merely to appear professional.

dbt

Analytics engineering is not the central learning objective here.

Kubernetes

No current problem requires orchestration at that level.

Redis

Do not create a new deduplication store unless the project produces a concrete need that DuckDB curated semantics cannot satisfy for this scope.

Schema Registry

Do not add it in the base version.

First learn explicit versioned contracts in code.

Revisit only if the project reaches a genuine contract-governance limitation.

MinIO

The local filesystem is sufficient to learn Parquet fundamentals.

Object-storage semantics can be a post-core extension.

Prometheus / Grafana

First implement observability through:

structured logs

counters

timing metrics

Only add a full monitoring stack if a concrete debugging/observability problem justifies it.

22. Initial Repository Structure

This is a starting target, not an enterprise abstraction mandate.

project4/
  src/
    config.py

    contracts/
      events.py

    producer/
      generator.py
      app.py

    consumer/
      app.py
      processor.py
      dlq.py

    storage/
      parquet_sink.py

    analytics/
      queries.sql

  tests/
    unit/
    integration/

  docs/
    decisions/
    diagrams/

  data/                  # gitignored

  docker-compose.yml
  pyproject.toml
  README.md

Do not create prematurely

interfaces/

repositories/

factory layers

inheritance hierarchies

generic service abstractions

An abstraction should enter when there is a real problem it solves.

23. Required Learning Workflow

Every future assistant should teach and build using this sequence:

Concept
    ↓
Minimal syntax / API
    ↓
Why it is needed here
    ↓
Small isolated example
    ↓
Student implementation
    ↓
Testing
    ↓
Verification
    ↓
Definition of Done
    ↓
Next step

Important behavioral rule

Do not paste the entire final system and ask the student to copy it.

The student should write and understand the implementation.

It is acceptable to provide:

a small focused snippet

a skeleton

a function signature

a test case

pseudocode

one minimal example

when that helps the student implement the real code.

Do not move artificially slowly

If a concept is simple and clearly understood, explain it and continue.

The goal is understanding, not ceremony.

24. Sprint Discipline

Before every sprint:

Inspect the current repository.

Determine what has actually been completed from code/tests/evidence.

State the sprint objective.

State what new concepts will be learned.

State the Definition of Done.

State what is explicitly not being built yet.

Only then begin implementation.

Do not mark a sprint complete because the code "looks done."

Require verification.

25. Sprint Map

Sprint

Topic

Expected Hours

Main Milestone

0

Scope + Decisions

1–2

Architecture frozen enough to start

1

Kafka Fundamentals

3–5

Local broker + first records

2

Event Contracts

2–4

Versioned validated events

3

Producer

3–5

Realistic deterministic event stream

4

Partitions + Consumer Groups

3–5

Ordering / scaling experiment

5

Offsets + At-Least-Once

4–6

Failure + replay understood

6

DLQ

2–4

Poison messages isolated

7

Parquet Micro-batching

4–7

Durable analytical storage

8

Replay + Dedup

3–5

Duplicates handled intentionally

9

DuckDB Analytics

3–5

Curated analytical layer

10

Schema Evolution

2–4

Mixed versions supported

11

Observability + Tests + CI

4–6

System verifiable and portable

12

Portfolio Finish

4–6

README/demo/interview-ready

26. Sprint 0 — Scope Freeze, Decisions, and Bootstrap

Expected time

1–2 hours

Objective

Freeze enough decisions to start while avoiding over-design.

Learn

problem framing

engineering tradeoffs

Architecture Decision Records (ADRs)

difference between "decision for now" and "permanent architecture"

Implement

clean repository

README skeleton

docs/decisions/

short ADRs for:

why event-driven

why Kafka

why Parquet

why DuckDB

why Spark is not included now

why Airflow is not included now

verify currently supported versions for:

Python

official Kafka Docker image

chosen Python Kafka client

proposed contract library

proposed Parquet writer

pin versions after verification

define initial:

main topic name

DLQ topic name

consumer group name

Testing / verification

environment boots

dependency compatibility check

import smoke test

python -m compileall or equivalent

Definition of Done

Every core technology can answer "Why is it here?"

No core dependency requires cloud or a credit card.

The exact Sprint 1 scope is clear.

The repository is simple enough to understand immediately.

Do NOT build yet

full producer

Pydantic/domain contracts

Parquet

DuckDB

CI

Red flag checkpoint

If Sprint 0 already requires 8–10 containers or a complex distributed stack, stop. The architecture has drifted.

27. Sprint 1 — Kafka Fundamentals and Local Broker

Expected time

3–5 hours

Objective

Understand Kafka as a system before writing significant application code.

Learn

broker

record

topic

partition

record key

offset

retention

replay concept

KRaft at a high level only

Do not turn this into Kafka administration training.

Implement

Docker Compose

one local Kafka broker using an official/supported image

test topic

Kafka CLI experiments:

create topic

describe topic

produce records

consume records

very small Python producer/consumer experiments

Testing / verification

produce approximately 10–20 records

consume them

inspect topic metadata

inspect offsets

restart the broker/setup and verify predictable startup

Definition of Done

The student can explain without looking at code:

topic

partition

key

offset

And:

Kafka starts through a documented command.

Records can be produced and consumed end-to-end.

Do NOT build yet

full domain models

DLQ

Parquet

multiple production consumers

Red flag checkpoint

If most time is going into Kafka configuration unrelated to the learning objective, simplify the configuration and return to a minimal development setup.

28. Sprint 2 — Versioned Event Contracts

Expected time

2–4 hours

Objective

Define explicit event contracts before the project starts passing arbitrary JSON.

Learn

data contract

envelope vs payload

schema version

contract validation

business validation

event time vs ingestion time

Implement

common event envelope

models for the four core event types

minimal business invariants

clean serialization/deserialization

explicit version handling

Suggested invariants

Examples:

amount must be positive

supported currency

required IDs

UTC timestamps

positive item counts where relevant

Testing / verification

valid JSON → model → JSON round trip

missing required field

wrong type

invalid amount

unsupported event type

unsupported schema version

Definition of Done

Every event type is documented.

Every event type has meaningful tests.

Invalid data fails predictably.

Validation errors are understandable.

No speculative fields exist "just in case."

Do NOT build yet

Schema Registry

complex compatibility framework

database schema

Red flag checkpoint

If the contract grows into dozens of fields, reduce it. The domain exists to support engineering concepts.

29. Sprint 3 — Realistic Deterministic Producer

Expected time

3–5 hours

Objective

Create a realistic enough event stream to test ordering, failures, replay, and analytics without depending on an external API.

Learn

producer acknowledgements at a practical level

delivery callback/error handling

Kafka keys

deterministic simulation

reproducibility with random seeds

Implement

event generator

valid order lifecycle generation

order_id as Kafka record key

configurable:

event count

generation rate

seed

deterministic generation for tests and demos

Plan dirty modes, but do not force all of them into this sprint.

Potential dirty modes:

duplicate logical event

malformed message

out-of-order event time

Testing / verification

same seed → same logical event sequence

approximately 1,000 events can be produced without silent delivery errors

producer errors are surfaced

producer can be stopped and rerun easily

Definition of Done

Producer generates a useful and reproducible stream.

No external API is required.

The generated lifecycle is coherent enough for later analytics.

Do NOT build yet

full consumer processing

Parquet sink

performance tuning

Red flag checkpoint

If work starts turning into a full store backend with inventory, user services, or product APIs, stop. That is domain scope creep.

30. Sprint 4 — Partitions, Keys, and Consumer Groups

Expected time

3–5 hours

Objective

Make Kafka's ordering and scaling model observable instead of treating Kafka as a black-box queue.

Learn

ordering within a partition

partition-key distribution

consumer groups

partition assignment

rebalancing

relationship between number of partitions and consumer parallelism

Implement

change main topic to three partitions

basic consumer that logs:

topic

partition

offset

key

event identity

run:

one consumer instance

two consumer instances in the same group

demonstrate that one order_id stays on the same partition

Testing / verification

key → partition consistency

distribution across partitions

assignment across two consumers

stop one consumer and observe reassignment

Definition of Done

The student can explain:

why two consumers in the same group do not both process every partition

what happens when there are more consumers than partitions

the exact scope of Kafka ordering

The ordering claim has been demonstrated, not merely repeated from documentation.

Do NOT build yet

final offset commit strategy

DLQ

Parquet

Red flag checkpoint

Do not add partitions because "production systems have many partitions." Add and study them because the experiment teaches ordering and parallelism.

31. Sprint 5 — Manual Offsets and At-Least-Once Semantics

Expected time

4–6 hours

Objective

Understand reliability semantics through real failure experiments.

Learn

current consumer position

committed offset

auto commit

manual commit

at-most-once

at-least-once

replay after crash

commit-before-process vs process-before-commit

Implement

disable automatic commit

simple temporary processing function

commit only after successful processing

deliberate failure injection at multiple points:

before processing

after processing, before commit

after commit

Testing / verification

Run explicit crash/restart experiments.

Observe:

when records replay

when records do not replay

what could be lost

what could be duplicated

Document results in something such as:

docs/failure-semantics.md

Definition of Done

The student can explain, in their own words:

why commit timing matters

difference between at-most-once and at-least-once

why processing before commit can create duplicates

why commit before processing can create loss

There is evidence of replay after a crash before commit.

No exactly-once claim exists.

Do NOT build yet

deduplication solution

Parquet

Kafka transactions

Red flag checkpoint

Do not "solve duplicates" before understanding why duplicates occur. Learn the semantics first.

32. Sprint 6 — Validation Failures and DLQ

Expected time

2–4 hours

Objective

Ensure poison messages neither crash the consumer forever nor disappear silently.

Learn

DLQ pattern

recoverable vs non-recoverable error

preserving source metadata

why DLQ is not a generic exception bucket

Implement

order-events-dlq-v1

Invalid contract / unsupported version should be published to the DLQ.

DLQ record should include:

original raw payload

validation error

source topic

source partition

source offset

failure timestamp

The source offset should be committed only after the DLQ publication is confirmed successful.

Testing / verification

Inject:

malformed JSON

missing required field

unsupported schema version

Verify:

bad record appears in DLQ

metadata is sufficient for debugging

main consumer continues processing following valid events

Definition of Done

Invalid events are traceable.

There is no infinite retry loop for an event that cannot become valid.

Valid events after poison data continue to flow.

Do NOT build yet

generic retry framework

DLQ management UI

automatic DLQ replay service

Red flag checkpoint

If every exception is automatically sent to the DLQ, stop. Infrastructure failure and bad data are different categories.

33. Sprint 7 — Micro-Batched Parquet Sink

Expected time

4–7 hours

Objective

Replace temporary processing with durable analytical storage while learning micro-batching, Parquet, file publishing, and commit boundaries.

Learn

Parquet

columnar storage

micro-batching

small-files problem

atomic local file publishing

relationship between durable output and Kafka offset commits

Implement

buffer records in micro-batches

flush based on a clear policy

normalize events to a stable Parquet sink schema

add Kafka/ingestion metadata columns

write to data/temp

close successful file

rename atomically into final partition directory

partition initially by event_date

commit relevant Kafka offsets only after the batch is durably published

When committing offsets, remember Kafka's committed position is conceptually the next offset to consume, not simply the last processed number.

Testing / verification

injected file write failure → no source commit

successful flush → readable Parquet

temp/incomplete files are ignored by analytics

tens of thousands of events do not create one file per event

file names are collision-safe

Definition of Done

This path works:

Producer
  → Kafka
  → Consumer
  → Parquet

And:

tested write failure does not silently lose data

layout is simple

layout is explainable

batch boundaries are understood

Do NOT build yet

object storage

Iceberg

full compaction service

benchmark-driven optimization that has not been measured

Red flag checkpoint

If a small demo generates hundreds or thousands of tiny Parquet files, stop and revisit batching/partitioning before continuing.

34. Sprint 8 — Replay, Duplicate Delivery, and Deduplication

Expected time

3–5 hours

Objective

Turn duplicates into a measured, intentional, explainable system behavior.

Learn

logical event identity

producer duplicate

duplicate delivery

replay

raw/bronze fidelity

curated semantics

Implement

Producer dirty mode

Allow sending the same logical event_id more than once.

Failure scenario

Inject a crash:

after Parquet rename
before offset commit

This should create replay and potentially duplicate raw rows.

Curated deduplication

Use DuckDB to expose a deduplicated view based on:

event_id

Use Kafka metadata where useful to deterministically choose one occurrence.

Because order_id is the Kafka key, replayed copies of the same event are expected to remain associated with the same Kafka partition in this design.

Metrics

At minimum:

raw_count
unique_event_count
duplicate_count

Testing / verification

Test separately:

producer sends duplicate logical event

duplicate delivery caused by replay

curated layer returns one logical event per event_id

no-data-loss check for unique logical event IDs in the tested scenario

Definition of Done

Bronze can contain duplicates intentionally.

Curated data returns one logical event per event_id.

Documentation explicitly says:

at-least-once

downstream deduplication

It does not say:

exactly-once

Do NOT build yet

Redis dedup store

Kafka transactions

distributed lock

Red flag checkpoint

If deduplication starts requiring an entirely new database solely to hide duplicate files, ask whether curated deduplication is the better solution for this portfolio scope.

35. Sprint 9 — DuckDB Analytics

Expected time

3–5 hours

Objective

Prove the event stream creates a useful data product and learn query-on-files without repeating the PostgreSQL warehouse architecture.

Learn

querying Parquet directly

partition discovery

partition pruning

curated views

event-lifecycle reconstruction

window functions on events

Implement

version-controlled SQL

deduplicated event view

order lifecycle reconstruction

meaningful metrics

anomaly queries

Minimum target

At least five analytical capabilities with actual business meaning.

Examples:

raw vs unique event counts

events by type

created / paid / cancelled / shipped orders

payment completion rate

cancellation rate

creation → payment latency

creation → shipment latency

anomaly detection

Testing / verification

deterministic seed dataset

known-answer analytics tests

mixed Parquet files / partitions

queries operate on fresh regenerated data

Definition of Done

At least five meaningful analytics exist.

No new database server is required.

Queries are documented in the demo.

Do NOT build yet

dashboard

BI platform

complex dimensional warehouse

Red flag checkpoint

If analytics grows into a BI project, stop. The purpose is to prove the data product is useful, not build a reporting company.

36. Sprint 10 — Schema Evolution

Expected time

2–4 hours

Objective

Demonstrate that the event contract is not frozen forever.

Learn

backward compatibility

additive change

breaking change

version-aware validation

normalization across versions

Implement

Create one small, justified v2.

Example:

Add optional:

sales_channel

to order_created.

The exact change should be reviewed before implementation. Do not create a version merely to check a box.

Producer should be able to emit:

v1

v2

Consumer should:

support both versions

normalize them to one stable sink schema

send unsupported future versions to the DLQ

Testing / verification

mixed v1/v2 stream

v1 still works

v2 field is preserved

unsupported version goes to DLQ

Definition of Done

compatibility behavior is documented

historical Parquet files do not need to be deleted

student can explain when a Schema Registry might become justified

Do NOT build yet

Schema Registry by default

ten artificial schema versions

Red flag checkpoint

If there is no business or learning reason for the schema change, do not invent a version solely to say "schema evolution."

37. Sprint 11 — Observability, Tests, CI, and Portability

Expected time

4–6 hours

Objective

Make the system diagnosable, verifiable, and reproducible from a clean clone.

Learn

practical observability

logs

counters

timings

unit vs integration testing in a broker/filesystem system

failure-semantics testing

Implement

Structured logs

Include useful context where appropriate:

event_id

order_id

partition

offset

event type

failure category

Lightweight metrics / counters

Examples:

consumed records

valid records

invalid records

DLQ records

batches flushed

files written

rows written

processing failures

Tests

contract unit tests

generator tests

storage helper tests

Kafka integration tests

DLQ integration tests

Parquet integration tests

DuckDB analytics tests

failure/replay tests

CI

Use CI only if it remains:

stable

zero cost

worth the setup time

Do not spend a disproportionate amount of time fighting hosted runner quirks.

Portability

Perform a clean-clone setup test.

Testing / verification

happy path

crash/replay path

bad data

sink failure

data directory is gitignored

no secrets

no paid credentials

Definition of Done

System can be recreated from a clean clone.

Test suite proves meaningful behavior.

Logs make failures understandable.

CI, if included, uses no paid infrastructure.

Do NOT build yet

Prometheus/Grafana stack

distributed tracing stack

heavy load-testing platform

Red flag checkpoint

If observability requires several new containers, ask:

What failure can we currently not understand without them?

If there is no strong answer, do not add them.

38. Sprint 12 — Portfolio Finish, Demo, and Interview Preparation

Expected time

4–6 hours

Objective

Turn a working system into a portfolio artifact that a recruiter/interviewer can understand quickly and that the student can explain deeply.

Learn

architecture communication

engineering storytelling

requirement → decision → tradeoff → evidence

portfolio scope vs production scope

Implement

README

Include:

problem

project goals

architecture

quickstart

core concepts

failure semantics

design decisions

tradeoffs

limitations

what would change in production

Diagrams

At minimum:

architecture diagram

event/data flow

failure/replay flow if useful

Documentation

demo guide

failure semantics document

ADRs

known limitations

interview question bank

The student's final interview answers should be written in the student's own words.

Optional sanity run

Run tens of thousands of events.

Up to approximately 100,000 is acceptable if:

laptop resources allow it

it teaches something

it does not turn into meaningless benchmarking

This is not a KPI requirement.

Testing / verification

Final demo should be able to show:

producer running

multiple Kafka partitions

two consumer instances in one group

poison event → DLQ

crash/replay

duplicate raw data

deduplicated curated result

mixed schema versions

DuckDB analytics

Definition of Done

Interviewer can understand within minutes why Project 4 is different from Project 3.

Every important README claim has code/test/demo evidence.

No documentation drift.

Student can explain failure semantics without reading the code.

Clean-clone demo works.

Do NOT build before finishing

Spark "just before release"

Airflow "just before release"

Kubernetes "just before release"

extra technology logos

cosmetic feature creep

Red flag checkpoint

If the project already proves its intended skills and the next feature adds little learning value, finish Project 4 and save the new dimension for Project 5.

39. Red Flag Protocol — Mandatory

Future assistants must not execute this guide blindly.

Raise an explicit red flag when any of the following appears.

Red flag: Technology Bingo

A tool is being introduced mainly because:

it appears in job ads

it looks impressive

it adds another logo to the README

Red flag: Production Theater

Examples:

Kubernetes

HA clusters

multi-broker production topology

service mesh

full distributed tracing stack

without a real portfolio problem requiring them.

Red flag: Infrastructure > Learning

If multiple consecutive sessions are dominated by:

networking

YAML

container configuration

infrastructure debugging

and the new Data Engineering concept is not advancing, reconsider the design.

Red flag: Project 3 overlap

If Project 4 starts becoming:

API
→ Python
→ validation
→ PostgreSQL

again without a meaningful new dimension.

Red flag: Tool before concept

If the student is writing Kafka/Parquet API calls but cannot explain:

partitions

offsets

commit timing

batches

delivery semantics

stop implementation and teach the concept.

Red flag: Premature abstraction

Avoid:

interface hierarchies

factories

repository patterns

generic service frameworks

before there is real duplication or pain.

Red flag: Style-only refactoring

Do not refactor merely because code could look "cleaner."

Refactor when it materially improves:

correctness

architecture

maintainability

testability

concept clarity

Red flag: Unverified claims

Never casually claim:

exactly once

fault tolerant

scalable

production ready

real time

without defining and demonstrating what the claim actually means.

Red flag: Happy-path-only project

The project is specifically supposed to teach failure semantics.

If tests do not include:

crash/replay

poison data

sink failure

the project is missing a core objective.

Red flag: Small-file explosion

If Parquet output becomes hundreds/thousands of tiny files during a small demo, stop and revisit the storage design.

Red flag: Domain creep

If the project becomes an e-commerce application instead of a data platform.

Red flag: Version inertia

Do not keep a dependency/version solely because this document mentioned it.

Versions must be re-verified when implementation begins.

40. What to Do When a Red Flag Appears

Before making a large change:

Stop.

State the problem in one sentence.

State the original decision.

Explain why the original decision was made.

Explain what new evidence or constraint appeared.

Present one or two reasonable alternatives.

Compare tradeoffs:

learning value

portfolio value

interview value

complexity

time to finish

Make a recommendation.

If the decision changes:

update the ADR

update this guide if necessary

update README/architecture docs when relevant

Important

"I would personally do it differently" is not enough reason to change the architecture.

But:

"We already decided this earlier" is not enough reason to keep a poor architecture.

Both sides require reasoning.

41. Technology Gate

Before adding any significant technology/dependency, answer:

1. What concrete problem does it solve right now?

2. What meaningful new concept will the student learn?

3. Why is the current stack insufficient?

4. What is the complexity/setup/testing/maintenance cost?

5. If its logo disappeared from the README, would it still deserve to exist?

If there are no strong answers, do not add it.

Particularly scrutinize:

Spark

Airflow

Redis

MinIO

Schema Registry

Prometheus

Grafana

Kubernetes

another database

Default stance:

not now

not:

never

42. How Future Chats Should Review Code

When the student sends code for review, prioritize in this order:

Correctness

Architecture / responsibility boundaries

Business and event semantics

Failure semantics

Maintainability

Testing

Evidence that the concept is understood

Style

Do not get stuck on style if the important engineering behavior is wrong.

Examples of important questions:

Is the offset committed at the correct time?

Does failure cause data loss?

Can the same event be processed twice?

Is that expected?

Is event ordering being assumed globally?

Does DLQ handling preserve debugging information?

Can an incomplete Parquet file be mistaken for valid data?

Does the contract actually express the business rules?

Is the code testable without unnecessary abstraction?

43. How Future Chats Should Progress

At the beginning of each new conversation:

Read this full file.

Inspect the current repository state.

Do not rely only on a previous chat summary if the repository is available.

Determine the current sprint from actual code/tests.

State what is already complete.

State the next sprint objective and DoD.

Continue only from there.

If the user sends an updated ZIP/repository:

inspect it

verify the current state

do not assume a previous implementation still matches the plan

44. Test Strategy

The test suite is not judged by the number of tests.

It is judged by the behaviors it proves.

Required categories

Contract tests

valid payloads

invalid payloads

missing fields

invalid business invariants

timestamps

versions

Generator tests

deterministic seed

valid lifecycle generation

dirty modes

Kafka integration tests

produce/consume

record keys

partition behavior

consumer group behavior

Offset / failure tests

no commit when processing fails

replay after crash before commit

DLQ integration tests

bad event goes to DLQ

source metadata preserved

consumer continues afterward

Parquet tests

expected schema

batch flush

readable files

temp-file behavior

failed write does not create valid-looking output

Dedup tests

producer duplicate

replay duplicate

curated uniqueness

DuckDB known-answer tests

Use deterministic datasets so expected results are known.

Schema evolution tests

v1 works

v2 works

mixed stream works

unsupported version is rejected/DLQ'd

Portability / smoke test

Fresh clone → setup → end-to-end path.

Mocking rule

Mocks are useful for isolated unit logic.

But this project must contain real integration scenarios involving actual:

Kafka

Parquet

DuckDB

Otherwise the project is not proving the concepts it was created to learn.

45. Project-Level Definition of Done

Project 4 is portfolio-ready only when all of the following are true.

Setup

Fresh clone can be started from documented instructions.

No hidden local knowledge is required.

No paid service is required.

No secret credential is required for the core project.

Producer

Generates realistic-enough order lifecycle events.

Is reproducible with a seed.

Is configurable.

Does not depend on an external API.

Kafka

Main topic has multiple partitions in the final demo.

order_id key strategy is demonstrated.

Ordering scope is understood.

Consumer-group behavior is demonstrated.

Reliability

Auto commit is disabled in the relevant consumer.

Commit semantics are intentional.

Crash before commit causes replay in a tested scenario.

Tested failure scenario does not silently lose unique logical data.

DLQ

Invalid/unsupported events can be found in the DLQ.

Source metadata is preserved.

Main processing continues after poison data.

Parquet

Data is written in micro-batches.

No file-per-event design.

Temp/incomplete files are not treated as final.

Storage layout is simple and documented.

Duplicates

Raw data may contain duplicates.

Duplicate behavior is measured.

Curated layer deduplicates by logical event identity.

Documentation does not falsely claim exactly-once.

DuckDB

Queries Parquet directly.

Curated view exists.

At least five meaningful analytical capabilities exist.

Known-answer analytics tests exist.

Schema evolution

At least one small justified evolution is demonstrated.

v1/v2 can coexist.

Unsupported future version is handled intentionally.

Observability

Logs contain enough context to investigate failures.

Useful counters/metrics exist.

Failure scenarios are diagnosable.

Tests

Happy path covered.

Crash/replay covered.

Bad data covered.

Sink failure covered.

Integration tests exist.

Documentation

README matches the real code.

Architecture diagram matches the real code.

Failure semantics are documented.

Demo guide is reproducible.

ADRs reflect actual decisions.

No documentation drift.

Understanding

The student can explain the important decisions without memorizing generated answers.

46. Interview Questions This Project Should Prepare

The project should naturally create strong interview discussion.

The student should eventually answer these in their own words.

Architecture

Why event-driven architecture instead of batch polling?

What problem is Kafka solving here?

Why is Kafka not the actual goal of the project?

Why use Parquet instead of sending everything into PostgreSQL?

Why DuckDB?

Kafka

Why is order_id the Kafka key?

What does the key guarantee?

What does it not guarantee?

What is a partition?

What is an offset?

What is a consumer group?

What happens if there are more consumers than partitions?

What happens when a consumer in the group dies?

What ordering does Kafka guarantee?

Reliability

What happens if the consumer crashes after processing but before commit?

Why not commit before processing?

Why do you call the system at-least-once?

Why don't you call it exactly-once?

What is replay?

How do you know your failure handling does not silently lose data?

Duplicates

What is the difference between a duplicate logical event and duplicate delivery?

Where do you deduplicate?

Why allow duplicates in bronze?

Why not add Redis just for deduplication?

Storage

Why Parquet?

Why columnar storage?

Why micro-batching?

Why not one file per event?

What is the small-files problem?

What is the difference between a Kafka partition and a Parquet/data partition?

Why partition by date first?

Contracts

Why does each event have schema_version?

What is backward compatibility?

What is an additive schema change?

When would Schema Registry become justified?

DLQ

What problem does a DLQ solve?

What should go to a DLQ?

What should not go to a DLQ?

Why preserve source topic/partition/offset?

Scale / production discussion

What would change at 1,000× the event volume?

What would you change if this ran in production?

When might Spark/Flink become useful?

When might object storage become useful?

When might Schema Registry become useful?

Why did you intentionally avoid Kubernetes?

47. Parking Lot — Possible Post-Core Extensions

These are not part of the baseline plan.

They exist here specifically so they are not impulsively inserted into the middle of the project.

Only consider them after the core project is complete or a genuine earlier need appears.

Possible extension: MinIO

Purpose:

Learn local object-storage semantics.

Only if object storage itself becomes a learning goal.

Possible extension: Schema Registry + Avro/Protobuf

Purpose:

Deeper cross-service contract governance.

Better after code-based schema evolution is already understood.

Possible extension: second independent consumer group

Example:

A second consumer derives a real-time aggregate or another data product.

Useful for demonstrating that multiple consumer groups can independently consume the same topic.

Possible extension: Parquet compaction

Only if the existing project produces a measurable small-file issue.

Possible extension: Spark / Iceberg

Preferably a separate Project 5 because it creates stronger portfolio differentiation.

Possible extension: Data/AI component

Only if the data platform genuinely feeds a useful AI/ML use case.

Do not add an LLM API merely to label the project "AI Engineering."

48. Stop Rule

Project 4 should not become endless.

After the Project Definition of Done is satisfied, every new feature must answer:

Does it teach a meaningful skill not already proven?

Does it clearly improve interview/portfolio value?

Is that value greater than starting Project 5 and learning a new dimension?

If the answer is not clearly yes:

Stop Project 4.

Document it.

Finish it.

Move on.

49. Expected Portfolio Story

The final portfolio should communicate range.

Project 3

Batch Data Engineering
+ REST/API ingestion
+ PostgreSQL
+ dimensional warehouse
+ incremental loading
+ reliability
+ SQL analytics

Project 4

Event-Driven Data Engineering
+ Kafka
+ consumer groups
+ offsets
+ at-least-once semantics
+ failure replay
+ data contracts
+ DLQ
+ Parquet
+ deduplicated analytics

Together

The intended signal is:

A student candidate who understands more than one Data Engineering paradigm, thinks about failure modes, tests engineering claims, and can explain why architectural decisions were made.

50. Exact Instructions for Every New Chat

Copy/preserve the following instruction as the behavioral contract for future assistants:

Read PROJECT_MASTER_GUIDE.md in full before proposing implementation. Inspect the actual current repository as well.

Treat the guide as the project's North Star, not as an unquestionable specification.

Before every sprint:

Verify the current repository state.

State what is already complete.

State the current sprint objective.

Explain the new concept before implementation.

State the Definition of Done.

State what we are intentionally not building yet.

Teach using:

concept → minimal syntax → why it matters here → small example → my implementation → testing → verification → next step

Do not give me an entire finished system to copy. I want to write and understand the implementation.

When reviewing my code, prioritize:

correctness → architecture → event/business semantics → failure semantics → maintainability → tests → concept understanding → style

Do not move to the next sprint until the current Definition of Done has been verified.

At the same time, do not follow this document blindly. If a decision written here no longer creates enough learning, portfolio, interview, or completion value, raise a RED FLAG before continuing.

A red flag must explain:

what the problem is

what the original decision was

why it was originally chosen

what changed or what new evidence appeared

one or two alternatives

the tradeoffs

the effect on learning value

the effect on portfolio/interview value

the complexity/time cost

Do not change architecture merely because another valid approach exists.

Do not keep a weak architecture merely because "we already decided."

Avoid Technology Bingo and Production Theater.

The project must remain ZERO COST.

Start from the current sprint only. Do not jump ahead.

51. Instructions for the Very First Build Conversation

For the first conversation that starts implementation:

Read this file.

Inspect the current repository if one exists.

Confirm the project is still aligned with the goals.

Start with Sprint 0 only.

Do not immediately generate the entire repository.

Verify current official support/versions before pinning:

Python

Kafka Docker image

Python Kafka client

contract library

Parquet writer

DuckDB

Establish the minimum working repository and ADRs.

Stop when Sprint 0 DoD is complete.

Then explicitly ask/confirm progression to Sprint 1 only in the normal conversational flow.

52. Technical Anchors — Re-Verify at Implementation Time

These are conceptual anchors, not permanent version locks.

Before implementation, future conversations should verify current official documentation.

Expected anchors:

Apache Kafka can run locally with an official/supported Docker setup.

Kafka consumer groups use committed offsets/checkpoints for recovery.

Commit timing affects delivery behavior.

The selected Python Kafka client should support disabling auto commit and explicit commit management.

Parquet is a columnar analytical file format.

DuckDB can query Parquet directly.

Partitioned Parquet datasets can be queried efficiently when partitioning is sensible.

Excessive partitions/small files can create overhead.

Do not trust stale version numbers in this guide.

53. Final Principle

The purpose of Project 4 is not to build the biggest architecture possible.

It is not to collect technology logos.

It is not to imitate Netflix.

It is not to create a project the student cannot explain.

The purpose is to produce a compact, correct, failure-aware event-driven data platform that teaches durable Data Engineering concepts and meaningfully expands the portfolio beyond Project 3.

At every step, return to this question:

Does this teach a useful skill or materially improve the portfolio and the ability to explain engineering decisions in an interview?

If not, it probably does not belong here.