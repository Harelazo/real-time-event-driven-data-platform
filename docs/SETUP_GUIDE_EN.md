# Real-Time Event-Driven Data Platform — Setup Guide

This guide explains how to run the Real-Time Event-Driven Data Platform from a fresh machine.

The project runs locally using:

* Python 3.14
* Apache Kafka through Docker Compose
* Parquet files on the local filesystem
* DuckDB
* Streamlit

No paid cloud services are required.

---

## 1. Prerequisites

Install:

* Git
* Docker Desktop
* Python 3.14
* Internet access for the initial dependency and Docker image downloads

The provided helper scripts use Bash.

The commands in this guide are intended for macOS, Linux, or another environment capable of running Bash scripts.

### Verify Git

```bash
git --version
```

### Verify Docker

```bash
docker --version
```

### Verify Docker Compose

```bash
docker compose version
```

### Verify Docker Desktop is running

```bash
docker info
```

If this command fails, start Docker Desktop before continuing.

### Verify Python 3.14

```bash
python3.14 --version
```

Expected major/minor version:

```text
Python 3.14
```

The project requires:

```text
>=3.14,<3.15
```

---

## 2. Clone the Repository

Clone the repository:

```bash
git clone https://github.com/Harelazo/real-time-event-driven-data-platform.git
```

Enter the project directory:

```bash
cd real-time-event-driven-data-platform
```

Important repository paths include:

```text
.github/
docs/
scripts/
sql/
src/
tests/

docker-compose.yml
pyproject.toml
README.md
```

---

## 3. Create the Python Environment

The repository includes:

```text
scripts/setup_python.sh
```

Run:

```bash
bash scripts/setup_python.sh
```

The script will:

1. Look for `python3.14`.
2. Create `.venv` if it does not already exist.
3. Activate the virtual environment.
4. Install the project and development dependencies in editable mode.
5. Run the complete pytest suite.

Internally, installation uses:

```bash
python -m pip install -e ".[dev]"
```

The environment includes the project dependencies:

```text
confluent-kafka
pydantic
pyarrow
duckdb
pytz
streamlit
pytest
```

### If Python 3.14 uses another executable name

The script supports overriding the Python executable through `PYTHON_BIN`.

Example:

```bash
PYTHON_BIN=/path/to/python3.14 \
  bash scripts/setup_python.sh
```

The selected interpreter must still be Python 3.14.

---

## 4. Activate the Virtual Environment

After setup completes:

```bash
source .venv/bin/activate
```

Your shell should now indicate that `.venv` is active.

The project is installed as a Python package, so normal commands do not require:

```text
PYTHONPATH=src
```

For example:

```bash
python -m producer.app
python -m consumer.app
python -m backfill.app
python -m quality.app
```

---

## 5. Run the Automated Tests

The setup script already runs the tests once.

They can also be executed manually:

```bash
python -m pytest -q
```

The test suite covers the main project behavior, including:

* event contracts
* deterministic event generation
* producer behavior
* Parquet publication
* micro-batching
* Kafka offset boundaries
* crash-after-publish behavior
* Bronze / Curated deduplication
* analytics
* schema evolution
* observability
* offline backfill
* Data Quality
* dashboard data loading

A live Kafka broker is not required for the automated test suite.

---

## 6. Start Kafka and Create the Topics

The repository includes:

```text
scripts/bootstrap_kafka.sh
```

Run:

```bash
bash scripts/bootstrap_kafka.sh
```

The script will:

```text
start the local Kafka broker
        ↓
wait until Kafka responds
        ↓
create required topics if missing
        ↓
describe both topics
```

The Docker Compose service uses:

```text
apache/kafka:4.3.1
```

and exposes Kafka on:

```text
localhost:9092
```

The expected clean-environment topics are:

### Main event topic

```text
orders.events.v1
```

Configuration:

```text
3 partitions
replication factor 1
```

### Dead-letter topic

```text
orders.events.dlq.v1
```

Configuration:

```text
1 partition
replication factor 1
```

### Important note about existing topics

The bootstrap script creates topics using:

```text
--if-not-exists
```

Therefore it creates the intended configuration on a clean local Kafka environment.

It does not automatically modify an already existing topic if that topic was previously created with a different partition count.

The final topic descriptions printed by the script can be used to inspect the actual local configuration.

---

## 7. Check Kafka

Check the Docker Compose service:

```bash
docker compose ps
```

The broker should be running.

You can also inspect its logs:

```bash
docker compose logs broker
```

---

## 8. Understand the Required Startup Order

For a new consumer group, the consumer is configured with:

```text
auto.offset.reset = latest
```

Therefore, for the normal demo flow:

```text
start consumer
        ↓
then produce events
```

Do not produce the initial demonstration events before starting the new consumer group if you expect that group to process them.

---

## 9. Start the First Consumer

Open a terminal inside the repository.

Activate the environment:

```bash
source .venv/bin/activate
```

Start the consumer:

```bash
python -m consumer.app \
  --client-id consumer-1 \
  --group-id portfolio-demo
```

The consumer connects to:

```text
orders.events.v1
```

and waits for records.

Important consumer configuration includes:

```text
enable.auto.commit = false
auto.offset.reset = latest
```

Kafka source offsets are committed explicitly by the application.

---

## 10. Optionally Start a Second Consumer

To demonstrate a consumer group, open another terminal:

```bash
source .venv/bin/activate
```

Run:

```bash
python -m consumer.app \
  --client-id consumer-2 \
  --group-id portfolio-demo
```

Both consumers now use:

```text
group.id = portfolio-demo
```

Kafka can distribute the three topic partitions between them.

The exact assignment may vary during rebalances.

---

## 11. Produce Deterministic Events

Open another terminal:

```bash
source .venv/bin/activate
```

Produce events:

```bash
python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 10
```

The producer sends events to:

```text
orders.events.v1
```

using:

```text
key = order_id
```

The producer uses:

```text
acks = all
```

and waits for pending deliveries before exiting.

The event generator is deterministic.

The same:

```text
event_count
seed
order_created_version
```

produces the same logical generated event sequence.

---

## 12. What the Consumer Does

For a valid event, the processing path is:

```text
Kafka record
        ↓
version-aware Pydantic validation
        ↓
normalization
        ↓
MicroBatch
        ↓
Parquet publication
        ↓
Kafka offset commit
```

The consumer buffers up to:

```text
100 records
```

or approximately:

```text
5 seconds
```

before flushing the current batch.

For a small producer run, allow a few seconds after the final event for the time-based flush to occur.

---

## 13. Bronze Data

Successfully processed valid records are persisted under:

```text
data/bronze/order_events/
```

The dataset is partitioned by:

```text
event_date
```

Example:

```text
data/
└── bronze/
    └── order_events/
        └── event_date=2026-01-01/
            └── batch_<uuid>.parquet
```

Each persisted row includes event fields plus Kafka ingestion metadata such as:

```text
kafka_topic
kafka_partition
kafka_offset
ingested_at
```

The local:

```text
data/
```

directory is generated data and is ignored by Git.

---

## 14. Run Data Quality

After Bronze data exists:

```bash
python -m quality.app
```

The application:

1. Reads existing Bronze Parquet.
2. Rebuilds the downstream DuckDB views.
3. Runs dataset-level quality checks.
4. Prints a JSON report.

The report contains:

```text
overall_status
summary
checks
```

Each check includes:

```text
check_name
status
observed
expected
details
```

Statuses are:

```text
PASS
WARN
FAIL
```

A Bronze duplicate can legitimately produce:

```text
WARN
```

because duplicate physical occurrences are possible under the project's at-least-once model.

A Curated duplicate is considered:

```text
FAIL
```

because Curated is expected to contain one logical event per `event_id`.

---

## 15. Run an Offline Rebuild / Backfill

Existing Bronze data can rebuild downstream analytical state without Kafka.

Run a full rebuild:

```bash
python -m backfill.app
```

The command prints a JSON summary including values such as:

```text
mode
event_date
curated_event_count
total_orders
paid_orders
cancelled_orders
shipped_orders
payment_completion_rate
cancellation_rate
avg_creation_to_payment_seconds
avg_creation_to_shipment_seconds
anomaly_count
```

### Date-bounded rebuild

To rebuild one Bronze date partition:

```bash
python -m backfill.app \
  --event-date 2026-01-01
```

The required date format is:

```text
YYYY-MM-DD
```

The backfill:

* reads already persisted Bronze
* does not consume Kafka
* does not rewrite Bronze
* reuses the existing Curated and SQL analytics logic

---

## 16. Open the Local Dashboard

After Bronze data exists, run:

```bash
streamlit run src/dashboard/app.py
```

Streamlit will print the local application address.

Open the dashboard in your browser.

The dashboard rebuilds analytical results from the existing Bronze dataset and displays:

### Overview

* Total Orders
* Payment Rate
* Cancellation Rate
* Bronze Duplicates

### Lifecycle

* Paid Orders
* Cancelled Orders
* Shipped Orders
* Unique Events
* Average Creation → Payment
* Average Creation → Shipment

### Additional views

* Duplicate Metrics
* Schema Versions
* Anomalies
* Data Quality

The sidebar supports:

```text
All dates
```

or:

```text
Specific date
```

The filter changes the data scope while reusing the same underlying analytics definitions.

---

## 17. Generate an Intentional Duplicate

The producer includes an optional dirty-data mode:

```bash
python -m producer.app \
  --event-count 20 \
  --seed 43 \
  --generation-rate 0 \
  --duplicate-first-event
```

This sends the first logical event twice.

The expected architecture behavior is:

```text
Bronze
→ may contain both physical occurrences
```

while:

```text
Curated
→ deduplicates by event_id
```

The duplicate is intentionally visible in Bronze rather than silently removed during ingestion.

---

## 18. Generate Schema Version 2 Events

`order_created` supports:

```text
schema_version = 1
```

and:

```text
schema_version = 2
```

Version 2 adds:

```text
sales_channel
```

Generate v2 `order_created` events with:

```bash
python -m producer.app \
  --event-count 20 \
  --seed 44 \
  --generation-rate 0 \
  --order-created-version 2
```

Both v1 and v2 are normalized into the stable downstream Parquet schema.

Historical v1 records have:

```text
sales_channel = NULL
```

while v2 can populate the field.

---

## 19. Failure-Injection Options

The consumer contains explicit failure-injection flags used for reliability demonstrations and testing.

Available options include:

```text
--crash-before-processing
--crash-after-processing
--crash-after-publish-before-commit
--crash-after-commit
```

Example:

```bash
python -m consumer.app \
  --client-id crash-demo \
  --group-id crash-demo-group \
  --crash-after-publish-before-commit
```

These flags are demonstration controls.

They are not normal production-mode features.

The most important scenario is:

```text
Parquet publish succeeds
        ↓
consumer crashes
        ↓
Kafka offset was not committed
        ↓
record can be replayed
        ↓
another Bronze occurrence may be created
        ↓
Curated deduplicates by event_id
```

For a structured demonstration of this behavior, use:

```text
docs/DEMO_GUIDE.md
```

---

## 20. Dead-Letter Queue Behavior

If a Kafka record fails supported Pydantic validation, the consumer creates a DLQ record containing:

```text
original_payload
validation_error
source_topic
source_partition
source_offset
failed_at
```

The record is published to:

```text
orders.events.dlq.v1
```

The application confirms DLQ delivery before explicitly committing the corresponding source Kafka message.

This prevents an invalid event from entering normal Bronze processing while preserving the failed source record for investigation.

The full poison-event demonstration is documented in:

```text
docs/DEMO_GUIDE.md
```

---

## 21. Stop the Consumers

Consumer applications can be stopped with:

```text
Ctrl+C
```

Each consumer closes its Kafka connection during shutdown.

---

## 22. Stop Kafka

When finished:

```bash
docker compose down
```

This stops and removes the local Compose container.

Because the current minimal Kafka setup does not define a persistent Docker volume, treat the local broker as disposable development infrastructure.

Bronze Parquet is stored separately on the host under:

```text
data/
```

---

## 23. Start the Project Again Later

From the repository:

### Activate Python

```bash
source .venv/bin/activate
```

### Start Kafka

```bash
bash scripts/bootstrap_kafka.sh
```

### Start a consumer

```bash
python -m consumer.app \
  --client-id consumer-1 \
  --group-id portfolio-demo-2
```

### Produce data

```bash
python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 10
```

Use a new consumer-group ID when you want a fresh demo group.

---

## 24. Reset Generated Bronze Data

To start with no local generated analytical data:

```bash
rm -rf data
```

The next successful consumer run will recreate the required Bronze directories.

This deletes local generated project data.

Do not run it if you need to preserve the current Bronze dataset.

---

## 25. Common Problem — Python 3.14 Not Found

If:

```bash
bash scripts/setup_python.sh
```

prints:

```text
Python 3.14 was not found.
```

verify:

```bash
python3.14 --version
```

The project intentionally targets Python 3.14.

Either install Python 3.14 or provide its executable explicitly:

```bash
PYTHON_BIN=/path/to/python3.14 \
  bash scripts/setup_python.sh
```

---

## 26. Common Problem — Docker Is Not Running

If:

```bash
bash scripts/bootstrap_kafka.sh
```

fails during Docker startup, verify:

```bash
docker info
```

If Docker is unavailable, start Docker Desktop and retry.

---

## 27. Common Problem — Port 9092 Is Already in Use

Kafka is exposed on:

```text
localhost:9092
```

If another application already uses that port, Docker may fail to start the broker.

Check the existing process or stop the conflicting local Kafka environment before starting this project.

---

## 28. Common Problem — Consumer Receives No Events

Check the startup order.

For a new group, the consumer uses:

```text
auto.offset.reset = latest
```

Recommended order:

```text
1. start Kafka
2. start consumer
3. start producer
```

Also verify that the consumer and producer both use the local broker:

```text
localhost:9092
```

---

## 29. Common Problem — Dashboard Says Bronze Data Was Not Found

The dashboard expects:

```text
data/bronze/order_events
```

to exist.

If it does not exist:

1. Start Kafka.
2. Start a consumer.
3. Produce valid events.
4. Allow the consumer to flush the batch.
5. Start Streamlit again.

---

## 30. Common Problem — Existing Kafka Topic Has the Wrong Partition Count

The bootstrap script uses:

```text
--create --if-not-exists
```

It does not reconcile an existing topic's configuration.

Inspect the descriptions printed by:

```bash
bash scripts/bootstrap_kafka.sh
```

For a completely disposable local environment, stopping and recreating the local Kafka environment is usually simpler than treating the helper script as a production topic-management system.

---

## 31. Minimal Fresh-Machine Flow

For a normal fresh setup, the essential sequence is:

### Terminal 1

```bash
git clone https://github.com/Harelazo/real-time-event-driven-data-platform.git
cd real-time-event-driven-data-platform

bash scripts/setup_python.sh
source .venv/bin/activate

bash scripts/bootstrap_kafka.sh

python -m consumer.app \
  --client-id consumer-1 \
  --group-id portfolio-demo
```

### Terminal 2

```bash
cd real-time-event-driven-data-platform
source .venv/bin/activate

python -m producer.app \
  --event-count 100 \
  --seed 42 \
  --generation-rate 10
```

After data is persisted:

```bash
python -m quality.app
```

Then:

```bash
streamlit run src/dashboard/app.py
```

That is enough to run the project's primary end-to-end local path.

---

## 32. Recommended Next Reading

For the project overview:

```text
README.md
```

For a deeper technical explanation:

```text
docs/PROJECT_WALKTHROUGH.md
```

For the structured interview demonstration:

```text
docs/DEMO_GUIDE.md
```

The setup guide explains how to run the system.

The walkthrough explains why it works the way it does.

The demo guide explains what to show.
