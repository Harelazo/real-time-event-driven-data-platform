# Real-Time Event-Driven Data Platform — Demo Guide

## Purpose

This guide provides a focused technical demonstration of the project.

It is not intended to show every command, test, or feature in the repository.

The goal is to demonstrate the most important engineering decisions in approximately 7–10 minutes:

```text
Architecture
→ Kafka partitions and consumer groups
→ Streaming ingestion
→ DLQ behavior
→ Bronze vs Curated
→ At-least-once semantics
→ Schema evolution
→ Data Quality
→ Offline backfill
→ Dashboard
```

The setup is assumed to be complete before the demo begins.

For installation instructions, use:

```text
docs/SETUP_GUIDE_EN.md
```

---

# 1. Before the Demo

Do not spend interview time installing dependencies.

Before presenting the project, verify:

```bash
source .venv/bin/activate

python -m pytest -q
```

Also verify:

```bash
docker info
```

and:

```bash
bash scripts/bootstrap_kafka.sh
```

The expected Kafka topics are:

```text
orders.events.v1
→ 3 partitions

orders.events.dlq.v1
→ 1 partition
```

---

# 2. Optional Clean Demo Reset

If existing local demo data is not needed, prepare a clean environment before the interview:

```bash
docker compose down
rm -rf data
bash scripts/bootstrap_kafka.sh
```

This gives the demo:

```text
empty local Kafka
+
empty Bronze
```

Do not perform this reset if existing local data needs to be preserved.

---

# 3. Files to Have Ready

Before beginning, have these files or views ready:

```text
README.md
docs/diagrams/architecture.png
docs/diagrams/failure-replay-flow.png
docs/diagrams/offline-backfill-flow.png
GitHub Actions page
```

Also prepare several terminal windows with:

```bash
source .venv/bin/activate
```

already executed.

The demo should feel like a walkthrough of a working system, not terminal setup.

---

# 4. Demo Part 1 — Architecture

## Show

Open:

```text
docs/diagrams/architecture.png
```

## Explain

Use the architecture from left to right:

```text
Producer
→ Kafka
→ Consumer
→ Validation
→ Normalization
→ Micro-Batch
→ Bronze Parquet
→ DuckDB Curated
→ Analytical SQL
→ Data Quality
→ Streamlit
```

Mention the invalid-event branch:

```text
Validation failure
→ DLQ
→ confirmed DLQ delivery
→ source offset commit
```

Then mention the separate offline path:

```text
Existing Bronze
→ Offline Backfill
→ Same Curated + SQL logic
```

## Main point

The project separates:

```text
event transport
storage
analytical representation
quality
presentation
```

instead of putting every responsibility into one application.

Suggested time:

```text
45 seconds
```

---

# 5. Demo Part 2 — Kafka Partitions and Consumer Group

Start Consumer 1:

```bash
python -m consumer.app \
  --client-id demo-consumer-1 \
  --group-id portfolio-demo
```

In another terminal start Consumer 2:

```bash
python -m consumer.app \
  --client-id demo-consumer-2 \
  --group-id portfolio-demo
```

## Show

The consumer logs should show partition assignment.

The topic contains:

```text
3 partitions
```

while:

```text
2 consumers
```

belong to the same consumer group.

Kafka distributes partition ownership between them.

## Explain

The important mental model is:

```text
same consumer group
→ consumers cooperate

different consumer groups
→ independent consumption
```

Also mention:

```text
key = order_id
```

so events for the same order follow Kafka's key-based partitioning strategy.

Suggested time:

```text
45 seconds
```

---

# 6. Demo Part 3 — Produce Deterministic Events

In another terminal:

```bash
python -m producer.app \
  --event-count 20 \
  --seed 42 \
  --generation-rate 0
```

Expected producer output ends with:

```text
Successfully delivered 20 events
```

Wait several seconds for the consumer's time-based micro-batch flush if necessary.

## Show

Consumer logs should show events being validated and processed.

Bronze files should appear under:

```text
data/bronze/order_events/
```

with a partition directory such as:

```text
event_date=2026-01-01/
```

## Explain

The event generator is deterministic.

The same:

```text
seed
+
event count
```

produces the same logical event sequence.

The consumer does:

```text
validate
→ normalize
→ micro-batch
→ publish Parquet
→ commit Kafka offsets
```

The important reliability rule is:

```text
publish before commit
```

Suggested time:

```text
45 seconds
```

---

# 7. Demo Part 4 — Poison Event and DLQ

Keep at least one normal consumer running.

Send an invalid payload directly to the main Kafka topic:

```bash
printf 'not-valid-json\n' | \
docker compose exec -T broker \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders.events.v1
```

## Show

The application should log a validation failure.

The record should not enter the normal Bronze path.

Inspect the DLQ:

```bash
docker compose exec -T broker \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders.events.dlq.v1 \
  --from-beginning \
  --max-messages 1
```

The DLQ record contains information such as:

```text
original_payload
validation_error
source_topic
source_partition
source_offset
failed_at
```

## Explain

The reliability order is:

```text
validation fails
→ publish to DLQ
→ confirm DLQ delivery
→ commit source record
```

The invalid event therefore:

```text
does not enter Bronze
```

but also:

```text
does not disappear silently
```

Suggested time:

```text
60 seconds
```

---

# 8. Demo Part 5 — Bronze vs Curated Deduplication

Produce an intentional duplicate:

```bash
python -m producer.app \
  --event-count 10 \
  --seed 43 \
  --generation-rate 0 \
  --duplicate-first-event
```

Wait for the consumer batch to flush.

Then run:

```bash
python -m quality.app
```

## Show

Bronze can contain more physical rows than unique logical events.

The Data Quality report can identify a Bronze duplicate as:

```text
WARN
```

## Explain

This distinction is intentional:

```text
Bronze
= persisted ingestion occurrences

Curated
= deduplicated analytical events
```

Curated deduplicates using:

```text
event_id
```

with deterministic ordering based on:

```text
ingested_at
→ kafka_partition
→ kafka_offset
```

A duplicate in Bronze is allowed under the project's reliability model.

A duplicate surviving into Curated would be:

```text
FAIL
```

Suggested time:

```text
60 seconds
```

---

# 9. Demo Part 6 — At-Least-Once Failure Semantics

Open:

```text
docs/diagrams/failure-replay-flow.png
```

## Explain the critical scenario

```text
Consumer processes event
        ↓
Parquet publication succeeds
        ↓
application crashes
        ↓
Kafka offset was not committed
        ↓
Kafka can replay the record
        ↓
another Bronze occurrence may appear
        ↓
Curated keeps one logical event
```

The project therefore claims:

```text
at-least-once
```

and explicitly does not claim:

```text
exactly-once
```

## Automated evidence

The critical commit boundary is covered by automated testing.

For a focused demonstration:

```bash
python -m pytest -q \
  tests/test_parquet_sink.py \
  -k crash_after_publish
```

The test verifies that:

```text
Parquet publication succeeds
+
failure is injected
+
Kafka commit is not called
```

## Main point

The project prefers:

```text
possible duplicate
```

over:

```text
silently losing unique data
```

and removes logical duplication downstream.

Suggested time:

```text
60 seconds
```

---

# 10. Optional Deep Dive — Live Kafka Crash / Replay

The live replay demonstration is optional.

Use it when the interviewer wants to explore Kafka offset behavior in more detail.

It requires more terminal coordination than the core demo.

Before doing it, use a consumer group that already has committed offsets for the topic partitions involved.

Start the consumer with:

```bash
python -m consumer.app \
  --client-id replay-demo \
  --group-id replay-demo-group \
  --crash-after-publish-before-commit
```

Produce new data only after that consumer is running.

The consumer will:

```text
consume
→ publish Parquet
→ intentionally crash before commit
```

Then restart the same group without the failure flag:

```bash
python -m consumer.app \
  --client-id replay-demo-restarted \
  --group-id replay-demo-group
```

The important observation is that an uncommitted source record can be delivered again.

This can create another Bronze occurrence of the same logical event.

For a short interview demo, the architecture diagram plus focused automated test is normally faster and less error-prone than spending several minutes coordinating a live crash.

---

# 11. Demo Part 7 — Schema Evolution

Produce version 2 events:

```bash
python -m producer.app \
  --event-count 10 \
  --seed 44 \
  --generation-rate 0 \
  --order-created-version 2
```

The existing dataset already contains version 1 events.

## Explain

`order_created` supports:

```text
v1
```

and:

```text
v2
```

Version 2 adds:

```text
sales_channel
```

Both versions are validated according to their own contract.

Then both are normalized into the same stable downstream schema.

For v1:

```text
sales_channel = NULL
```

For v2:

```text
sales_channel = value
```

Historical Bronze files are not rewritten.

DuckDB reads compatible old and new files using:

```text
union_by_name = true
```

Unsupported future versions are rejected and follow the DLQ path.

## Main point

Schema evolution is handled through:

```text
explicit versioning
+
version-aware validation
+
stable normalization
```

rather than rewriting historical data.

Suggested time:

```text
60 seconds
```

---

# 12. Demo Part 8 — Data Quality

Run:

```bash
python -m quality.app
```

## Show

The report contains:

```text
overall status
PASS count
WARN count
FAIL count
individual checks
```

## Explain

Pydantic and Data Quality solve different problems.

```text
Pydantic
= is one event valid?
```

while:

```text
Data Quality
= does the persisted dataset still
  satisfy its expected guarantees?
```

A particularly useful example is:

```text
Bronze duplicate
→ WARN
```

versus:

```text
Curated duplicate
→ FAIL
```

because the two layers have different contracts.

Suggested time:

```text
45 seconds
```

---

# 13. Demo Part 9 — Offline Backfill

Open:

```text
docs/diagrams/offline-backfill-flow.png
```

Then stop Kafka if you want to make the separation especially visible:

```bash
docker compose down
```

Now run:

```bash
python -m backfill.app
```

## Show

The analytical report still works even though Kafka is no longer running.

## Explain

The path is:

```text
Existing Bronze Parquet
→ Curated deduplication
→ existing analytical SQL
→ rebuilt analytical state
```

The backfill:

```text
does not consume Kafka
does not modify Bronze
does not duplicate transformation logic
```

It reuses the same:

```text
Curated
+
SQL
```

logic already used by the normal analytical path.

## Important distinction

```text
Kafka replay
= read source messages again
```

while:

```text
Offline backfill
= rebuild downstream state
  from already persisted Bronze
```

Suggested time:

```text
60 seconds
```

---

# 14. Demo Part 10 — Dashboard

With Bronze still available, run:

```bash
streamlit run src/dashboard/app.py
```

Kafka does not need to be running for the dashboard to analyze existing Bronze data.

## Show

The dashboard includes:

```text
Total Orders
Payment Rate
Cancellation Rate
Bronze Duplicates
Lifecycle Metrics
Schema Versions
Anomalies
Data Quality
```

Also show the:

```text
event_date
```

filter.

## Explain

The most important dashboard design decision is:

```text
SQL / Quality
= calculate

dashboard/data.py
= retrieve

dashboard/app.py
= present
```

The dashboard does not create another copy of the business logic.

Suggested time:

```text
60 seconds
```

---

# 15. Demo Part 11 — Tests and CI

Do not spend interview time running the entire suite unless requested.

Show that:

```text
tests/
```

covers the main behavior.

Then show:

```text
.github/workflows/tests.yml
```

or the successful GitHub Actions run.

The CI flow is:

```text
checkout
→ Python 3.14
→ editable installation
→ pytest
```

## Explain

Kafka-dependent application behavior is isolated using deterministic tests and test doubles where appropriate.

The live local demo provides the real Kafka evidence for:

```text
message transport
partitions
consumer groups
DLQ
```

while automated tests verify internal processing boundaries consistently.

Suggested time:

```text
30 seconds
```

---

# 16. Recommended Closing Explanation

Finish the demo by returning to the architecture diagram.

A concise project summary is:

```text
The project is an event-driven order data platform built around
at-least-once Kafka ingestion.

Events are validated and micro-batched into Parquet Bronze.

Because persistence happens before offset commit, replay can create
physical duplicates.

Bronze preserves those ingestion occurrences, while DuckDB Curated
deduplicates them deterministically for analytics.

Supported schema versions normalize into one stable downstream schema.

Persisted Bronze can rebuild the analytical state offline without Kafka.

Dataset-level Data Quality validates guarantees that cannot be checked
by individual-event validation alone.

The final analytics are presented through a local Streamlit dashboard.
```

Do not memorize this paragraph word for word.

The purpose is to understand the sequence well enough to explain it naturally.

---

# 17. What Not to Spend Time On

During a short demo, do not spend several minutes showing:

```text
virtual environment creation
dependency installation
Docker image downloads
every pytest test
every SQL query
every consumer log
all failure-injection flags
all producer options
```

Those things are documented and available if the interviewer asks.

The demo should focus on engineering decisions and evidence.

---

# 18. If Only Five Minutes Are Available

Use this shortened version:

```text
1. Architecture diagram
2. Two consumers + deterministic producer
3. Bronze vs Curated duplicate behavior
4. Failure/replay diagram
5. Schema v1/v2
6. Data Quality
7. Stop Kafka → run offline backfill
8. Dashboard
```

Skip detailed setup and optional failure-injection commands.

---

# 19. If the Interviewer Wants a Deep Dive

Useful topics to expand are:

```text
Why commit happens after persistence
Why Bronze allows duplicates
Why Curated deduplicates by event_id
Why Kafka metadata is persisted
How consumer groups distribute partitions
Why historical Bronze is not rewritten
Why union_by_name is required
Kafka replay vs offline backfill
Pydantic vs Data Quality
Why analytics do not live inside Streamlit
What would change in production
```

The detailed technical reference for those discussions is:

```text
docs/PROJECT_WALKTHROUGH.md
```

---

# 20. Demo Mental Model

Remember this sequence:

```text
TRANSPORT
Kafka

        ↓

VALIDATE
Pydantic

        ↓

PERSIST
Bronze Parquet

        ↓

DEDUPLICATE
DuckDB Curated

        ↓

ANALYZE
SQL

        ↓

VERIFY
Data Quality

        ↓

PRESENT
Streamlit
```

And remember the main reliability equation:

```text
AT-LEAST-ONCE
+
POSSIBLE BRONZE DUPLICATES
+
DETERMINISTIC CURATED DEDUP
```

That is the core engineering story of the project.
