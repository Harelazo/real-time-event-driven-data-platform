import json
import logging

from consumer.observability import ConsumerMetrics
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from contracts.events import (
    OrderCreatedEventV2,
    OrderCreatedPayloadV2,
)
import pyarrow.parquet as pq
import pytest

from consumer.app import flush_batch
from consumer.batch import MicroBatch
from producer.generator import generate_events
from storage.parquet_sink import (
    PARQUET_SCHEMA,
    normalize_event,
    publish_rows,
)


def make_row(*, offset: int = 0):
    event = generate_events(
        event_count=1,
        seed=42,
    )[0]

    return normalize_event(
        event,
        kafka_topic="orders.events.v1",
        kafka_partition=0,
        kafka_offset=offset,
        ingested_at=datetime(
            2026,
            8,
            25,
            12,
            0,
            tzinfo=UTC,
        ),
    )


def test_successful_publish_creates_readable_parquet(tmp_path):
    row = make_row(offset=10)

    published_files = publish_rows(
        [row],
        data_dir=tmp_path,
    )

    assert len(published_files) == 1

    parquet_path = published_files[0]

    assert parquet_path.exists()
    assert parquet_path.suffix == ".parquet"

    table = pq.ParquetFile(parquet_path).read()

    assert table.schema == PARQUET_SCHEMA
    assert table.num_rows == 1

    assert table.column(
        "kafka_offset"
    ).to_pylist() == [10]

    assert table.column(
        "order_id"
    ).to_pylist() == [row["order_id"]]


def test_published_file_names_are_collision_safe(tmp_path):
    row = make_row()

    first_path = publish_rows(
        [row],
        data_dir=tmp_path,
    )[0]

    second_path = publish_rows(
        [row],
        data_dir=tmp_path,
    )[0]

    assert first_path != second_path
    assert first_path.exists()
    assert second_path.exists()


def test_batch_tracks_next_offset_per_partition():
    batch = MicroBatch(
        max_records=100,
        max_wait_seconds=60,
    )

    row = make_row()

    batch.add(
        row,
        topic="orders.events.v1",
        partition=0,
        offset=10,
    )

    batch.add(
        row,
        topic="orders.events.v1",
        partition=1,
        offset=20,
    )

    batch.add(
        row,
        topic="orders.events.v1",
        partition=0,
        offset=11,
    )

    assert batch.next_offsets() == {
        ("orders.events.v1", 0): 12,
        ("orders.events.v1", 1): 21,
    }


def test_many_events_do_not_create_one_file_per_event(tmp_path):
    batch = MicroBatch(
        max_records=100,
        max_wait_seconds=60,
    )

    base_row = make_row()

    published_files = []

    for offset in range(10_000):
        row = dict(base_row)
        row["kafka_offset"] = offset

        batch.add(
            row,
            topic="orders.events.v1",
            partition=0,
            offset=offset,
        )

        if batch.should_flush():
            published_files.extend(
                publish_rows(
                    batch.rows(),
                    data_dir=tmp_path,
                )
            )

            batch.clear()

    if not batch.is_empty():
        published_files.extend(
            publish_rows(
                batch.rows(),
                data_dir=tmp_path,
            )
        )

        batch.clear()

    assert len(published_files) == 100
    assert len(published_files) < 10_000


def test_temp_files_are_outside_published_dataset(tmp_path):
    temp_dir = tmp_path / "temp"
    temp_dir.mkdir(parents=True)

    incomplete_file = temp_dir / "incomplete.tmp"
    incomplete_file.write_bytes(
        b"not a parquet file"
    )

    publish_rows(
        [make_row()],
        data_dir=tmp_path,
    )

    published_files = list(
        (
            tmp_path
            / "bronze"
            / "order_events"
        ).glob(
            "event_date=*/*.parquet"
        )
    )

    assert len(published_files) == 1

    assert incomplete_file.exists()

    assert incomplete_file not in published_files


class FakeConsumer:
    def __init__(self):
        self.commit_called = False

    def commit(self, *args, **kwargs):
        self.commit_called = True

        raise AssertionError(
            "commit must not be called"
        )
def test_write_failure_does_not_commit_source_offsets(
    monkeypatch,
    caplog,
):
    batch = MicroBatch(
        max_records=100,
        max_wait_seconds=60,
    )

    batch.add(
        make_row(offset=25),
        topic="orders.events.v1",
        partition=0,
        offset=25,
    )

    consumer = FakeConsumer()
    metrics = ConsumerMetrics()

    def fail_publish(rows):
        raise OSError(
            "simulated parquet write failure"
        )

    monkeypatch.setitem(
        flush_batch.__globals__,
        "publish_rows",
        fail_publish,
    )

    with caplog.at_level(
        logging.ERROR,
        logger="event_consumer",
    ):
        with pytest.raises(
            OSError,
            match="simulated parquet write failure",
        ):
            flush_batch(
                consumer,
                batch,
                metrics=metrics,
            )

    assert consumer.commit_called is False
    assert batch.is_empty() is False

    assert metrics.processing_failures == 1
    assert metrics.rows_written == 0
    assert metrics.files_written == 0
    assert metrics.batches_flushed == 0

    log_record = json.loads(
        caplog.records[-1].getMessage()
    )

    assert log_record[
        "event"
    ] == "batch_publish_failed"

    assert log_record[
        "failure_category"
    ] == "parquet_sink"

    assert log_record["rows"] == 1

    assert (
        log_record["error"]
        == "simulated parquet write failure"
    )
    def fail_publish(rows):
        raise OSError(
            "simulated parquet write failure"
        )

    monkeypatch.setitem(
        flush_batch.__globals__,
        "publish_rows",
        fail_publish,
    )

    with pytest.raises(
        OSError,
        match="simulated parquet write failure",
    ):
        flush_batch(
            consumer,
            batch,
        )

    assert consumer.commit_called is False
    assert batch.is_empty() is False


def test_crash_after_publish_does_not_commit_source_offsets(
    monkeypatch,
    caplog,
):
    batch = MicroBatch(
        max_records=100,
        max_wait_seconds=60,
    )

    batch.add(
        make_row(offset=30),
        topic="orders.events.v1",
        partition=0,
        offset=30,
    )

    consumer = FakeConsumer()
    metrics = ConsumerMetrics()

    publish_called = False

    def successful_publish(rows):
        nonlocal publish_called

        publish_called = True

        return ["published.parquet"]

    monkeypatch.setitem(
        flush_batch.__globals__,
        "publish_rows",
        successful_publish,
    )

    with caplog.at_level(
        logging.ERROR,
        logger="event_consumer",
    ):
        with pytest.raises(
            RuntimeError,
            match=(
                "Crash after Parquet publish "
                "and before Kafka commit"
            ),
        ):
            flush_batch(
                consumer,
                batch,
                crash_after_publish_before_commit=True,
                metrics=metrics,
            )

    assert publish_called is True
    assert consumer.commit_called is False
    assert batch.is_empty() is False

    assert metrics.files_written == 1
    assert metrics.rows_written == 1
    assert metrics.batches_flushed == 0
    assert metrics.processing_failures == 1

    log_record = json.loads(
        caplog.records[-1].getMessage()
    )

    assert log_record[
        "event"
    ] == "processing_failed"

    assert log_record[
        "failure_category"
    ] == "failure_injection"

    assert log_record[
        "stage"
    ] == "after_parquet_before_commit"

    assert log_record["rows"] == 1
    assert log_record["files"] == 1
    
    def successful_publish(rows):
        nonlocal publish_called

        publish_called = True

        return ["published.parquet"]

    monkeypatch.setitem(
        flush_batch.__globals__,
        "publish_rows",
        successful_publish,
    )

    with pytest.raises(
        RuntimeError,
        match=(
            "Crash after Parquet publish "
            "and before Kafka commit"
        ),
    ):
        flush_batch(
            consumer,
            batch,
            crash_after_publish_before_commit=True,
        )

    assert publish_called is True
    assert consumer.commit_called is False
    assert batch.is_empty() is False

def test_v1_and_v2_normalize_to_stable_parquet_schema(
    tmp_path,
):
    v1_event = generate_events(
        event_count=1,
        seed=42,
    )[0]

    v2_event = OrderCreatedEventV2(
        event_id=UUID(
            "550e8400-e29b-41d4-a716-446655440010"
        ),
        event_type="order_created",
        schema_version=2,
        occurred_at=v1_event.occurred_at,
        order_id="order-42-v2",
        payload=OrderCreatedPayloadV2(
            customer_id="customer-v2",
            amount=Decimal("219.90"),
            currency="USD",
            item_count=3,
            sales_channel="web",
        ),
    )

    v1_row = normalize_event(
        v1_event,
        kafka_topic="orders.events.v1",
        kafka_partition=0,
        kafka_offset=10,
        ingested_at=datetime(
            2026,
            8,
            26,
            12,
            0,
            tzinfo=UTC,
        ),
    )

    v2_row = normalize_event(
        v2_event,
        kafka_topic="orders.events.v1",
        kafka_partition=0,
        kafka_offset=11,
        ingested_at=datetime(
            2026,
            8,
            26,
            12,
            0,
            1,
            tzinfo=UTC,
        ),
    )

    assert v1_row["sales_channel"] is None
    assert v2_row["sales_channel"] == "web"

    published_files = publish_rows(
        [v1_row, v2_row],
        data_dir=tmp_path,
    )

    assert len(published_files) == 1

    table = pq.ParquetFile(
        published_files[0]
    ).read()

    assert table.schema == PARQUET_SCHEMA

    assert table.column(
        "sales_channel"
    ).to_pylist() == [
        None,
        "web",
    ]