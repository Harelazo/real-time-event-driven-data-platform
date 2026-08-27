import json
import logging

from consumer.observability import ConsumerMetrics, log_event


def test_consumer_metrics_start_at_zero():
    metrics = ConsumerMetrics()

    assert metrics.snapshot() == {
        "consumed_records": 0,
        "valid_records": 0,
        "invalid_records": 0,
        "dlq_records": 0,
        "batches_flushed": 0,
        "files_written": 0,
        "rows_written": 0,
        "processing_failures": 0,
    }


def test_consumer_metrics_track_processing_counts():
    metrics = ConsumerMetrics()

    metrics.consumed_records += 3
    metrics.valid_records += 2
    metrics.invalid_records += 1
    metrics.dlq_records += 1
    metrics.batches_flushed += 1
    metrics.files_written += 1
    metrics.rows_written += 2
    metrics.processing_failures += 1

    assert metrics.snapshot() == {
        "consumed_records": 3,
        "valid_records": 2,
        "invalid_records": 1,
        "dlq_records": 1,
        "batches_flushed": 1,
        "files_written": 1,
        "rows_written": 2,
        "processing_failures": 1,
    }


def test_log_event_writes_structured_json(caplog):
    with caplog.at_level(
        logging.INFO,
        logger="event_consumer",
    ):
        log_event(
            "event_validated",
            event_id="event-123",
            order_id="order-42-000001",
            partition=2,
            offset=81,
            event_type="order_created",
        )

    assert len(caplog.records) == 1

    record = json.loads(
        caplog.records[0].getMessage()
    )

    assert record["event"] == "event_validated"
    assert record["level"] == "INFO"
    assert record["event_id"] == "event-123"
    assert record["order_id"] == "order-42-000001"
    assert record["partition"] == 2
    assert record["offset"] == 81
    assert record["event_type"] == "order_created"

    assert "timestamp" in record


def test_failure_log_contains_failure_category(caplog):
    with caplog.at_level(
        logging.ERROR,
        logger="event_consumer",
    ):
        log_event(
            "processing_failed",
            level=logging.ERROR,
            failure_category="parquet_sink",
            partition=1,
            offset=25,
            error="disk write failed",
        )

    assert len(caplog.records) == 1

    record = json.loads(
        caplog.records[0].getMessage()
    )

    assert record["event"] == "processing_failed"
    assert record["level"] == "ERROR"
    assert record["failure_category"] == "parquet_sink"
    assert record["partition"] == 1
    assert record["offset"] == 25
    assert record["error"] == "disk write failed"