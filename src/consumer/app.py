import argparse
import json
import logging
from datetime import datetime, timezone
from time import perf_counter

from confluent_kafka import Consumer, Producer, TopicPartition
from pydantic import ValidationError

from consumer.batch import MicroBatch
from consumer.observability import (
    ConsumerMetrics,
    configure_logging,
    log_event,
    log_metrics,
)
from contracts.events import event_adapter
from storage.parquet_sink import normalize_event, publish_rows


TOPIC = "orders.events.v1"
DLQ_TOPIC = "orders.events.dlq.v1"

MAX_BATCH_RECORDS = 100
MAX_BATCH_WAIT_SECONDS = 5.0


def format_partitions(partitions):
    return ", ".join(
        f"{partition.topic}[{partition.partition}]"
        for partition in partitions
    )


def on_assign(consumer, partitions):
    log_event(
        "partitions_assigned",
        partitions=format_partitions(partitions),
    )


def on_revoke(consumer, partitions):
    log_event(
        "partitions_revoked",
        partitions=format_partitions(partitions),
    )


def process_message(message, client_id: str):
    key = (
        message.key().decode("utf-8")
        if message.key() is not None
        else None
    )

    event = event_adapter.validate_json(message.value())

    log_event(
        "event_validated",
        client_id=client_id,
        topic=message.topic(),
        partition=message.partition(),
        offset=message.offset(),
        key=key,
        event_id=event.event_id,
        event_type=event.event_type,
        order_id=event.order_id,
        schema_version=event.schema_version,
    )

    return event


def build_dlq_record(message, error):
    return {
        "original_payload": message.value().decode(
            "utf-8",
            errors="replace",
        ),
        "validation_error": str(error),
        "source_topic": message.topic(),
        "source_partition": message.partition(),
        "source_offset": message.offset(),
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }


def publish_to_dlq(producer, dlq_record):
    delivery_result = {
        "delivered": False,
        "error": None,
    }

    def delivery_callback(error, message):
        if error is not None:
            delivery_result["error"] = error
            return

        delivery_result["delivered"] = True

    producer.produce(
        topic=DLQ_TOPIC,
        value=json.dumps(dlq_record).encode("utf-8"),
        on_delivery=delivery_callback,
    )

    remaining = producer.flush()

    if remaining != 0:
        raise RuntimeError("DLQ publish did not complete")

    if delivery_result["error"] is not None:
        raise RuntimeError(
            f"DLQ publish failed: {delivery_result['error']}"
        )

    if not delivery_result["delivered"]:
        raise RuntimeError("DLQ delivery was not confirmed")


def flush_batch(
    consumer: Consumer,
    batch: MicroBatch,
    crash_after_publish_before_commit: bool = False,
    metrics: ConsumerMetrics | None = None,
) -> bool:
    if batch.is_empty():
        return False

    started_at = perf_counter()

    rows = batch.rows()
    next_offsets = batch.next_offsets()

    try:
        published_files = publish_rows(rows)

    except Exception as error:
        if metrics is not None:
            metrics.processing_failures += 1

        log_event(
            "batch_publish_failed",
            level=logging.ERROR,
            failure_category="parquet_sink",
            rows=len(rows),
            duration_ms=round(
                (perf_counter() - started_at) * 1000,
                2,
            ),
            error=str(error),
        )

        raise

    if metrics is not None:
        metrics.files_written += len(published_files)
        metrics.rows_written += len(rows)

    if crash_after_publish_before_commit:
        if metrics is not None:
            metrics.processing_failures += 1

        log_event(
            "processing_failed",
            level=logging.ERROR,
            failure_category="failure_injection",
            stage="after_parquet_before_commit",
            rows=len(rows),
            files=len(published_files),
        )

        raise RuntimeError(
            "Crash after Parquet publish and before Kafka commit"
        )

    offsets_to_commit = [
        TopicPartition(
            topic,
            partition,
            next_offset,
        )
        for (topic, partition), next_offset
        in sorted(next_offsets.items())
    ]

    try:
        consumer.commit(
            offsets=offsets_to_commit,
            asynchronous=False,
        )

    except Exception as error:
        if metrics is not None:
            metrics.processing_failures += 1

        log_event(
            "batch_commit_failed",
            level=logging.ERROR,
            failure_category="kafka_commit",
            rows=len(rows),
            error=str(error),
        )

        raise

    batch.clear()

    if metrics is not None:
        metrics.batches_flushed += 1

    committed_positions = [
        (
            f"{offset.topic}"
            f"[{offset.partition}]"
            f"={offset.offset}"
        )
        for offset in offsets_to_commit
    ]

    log_event(
        "batch_flushed",
        records=len(rows),
        files=len(published_files),
        committed_positions=committed_positions,
        duration_ms=round(
            (perf_counter() - started_at) * 1000,
            2,
        ),
    )

    return True


def run_consumer(
    client_id: str,
    group_id: str,
    crash_after_processing: bool,
    crash_before_processing: bool,
    crash_after_commit: bool,
    crash_after_publish_before_commit: bool,
):
    configure_logging()

    metrics = ConsumerMetrics()

    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": group_id,
        "client.id": client_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    })

    producer = Producer({
        "bootstrap.servers": "localhost:9092",
    })

    batch = MicroBatch(
        max_records=MAX_BATCH_RECORDS,
        max_wait_seconds=MAX_BATCH_WAIT_SECONDS,
    )

    shutting_down = False

    def handle_revoke(consumer, partitions):
        if not shutting_down and not batch.is_empty():
            log_event(
                "rebalance_flush_started",
                pending_records=len(batch.rows()),
            )

            flush_batch(
                consumer,
                batch,
                crash_after_publish_before_commit=(
                    crash_after_publish_before_commit
                ),
                metrics=metrics,
            )

        on_revoke(
            consumer,
            partitions,
        )

    consumer.subscribe(
        [TOPIC],
        on_assign=on_assign,
        on_revoke=handle_revoke,
    )

    log_event(
        "consumer_started",
        client_id=client_id,
        group_id=group_id,
        topic=TOPIC,
    )

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                if batch.should_flush():
                    committed = flush_batch(
                        consumer,
                        batch,
                        crash_after_publish_before_commit=(
                            crash_after_publish_before_commit
                        ),
                        metrics=metrics,
                    )

                    if committed and crash_after_commit:
                        metrics.processing_failures += 1

                        log_event(
                            "processing_failed",
                            level=logging.ERROR,
                            failure_category="failure_injection",
                            stage="after_commit",
                        )

                        raise RuntimeError(
                            "Crash after commit"
                        )

                continue

            if message.error():
                metrics.processing_failures += 1

                log_event(
                    "consumer_error",
                    level=logging.ERROR,
                    failure_category="kafka_consumer",
                    error=str(message.error()),
                )

                continue

            metrics.consumed_records += 1

            if crash_before_processing:
                metrics.processing_failures += 1

                log_event(
                    "processing_failed",
                    level=logging.ERROR,
                    failure_category="failure_injection",
                    stage="before_processing",
                    topic=message.topic(),
                    partition=message.partition(),
                    offset=message.offset(),
                )

                raise RuntimeError(
                    "Crash before processing"
                )

            try:
                event = process_message(
                    message,
                    client_id,
                )

            except ValidationError as error:
                metrics.invalid_records += 1

                log_event(
                    "event_invalid",
                    level=logging.WARNING,
                    failure_category="validation",
                    topic=message.topic(),
                    partition=message.partition(),
                    offset=message.offset(),
                    error=str(error),
                )

                if not batch.is_empty():
                    committed = flush_batch(
                        consumer,
                        batch,
                        crash_after_publish_before_commit=(
                            crash_after_publish_before_commit
                        ),
                        metrics=metrics,
                    )

                    if committed and crash_after_commit:
                        metrics.processing_failures += 1

                        log_event(
                            "processing_failed",
                            level=logging.ERROR,
                            failure_category="failure_injection",
                            stage="after_commit",
                        )

                        raise RuntimeError(
                            "Crash after commit"
                        )

                dlq_record = build_dlq_record(
                    message,
                    error,
                )

                try:
                    publish_to_dlq(
                        producer,
                        dlq_record,
                    )

                except Exception as dlq_error:
                    metrics.processing_failures += 1

                    log_event(
                        "dlq_publish_failed",
                        level=logging.ERROR,
                        failure_category="dlq_publish",
                        topic=message.topic(),
                        partition=message.partition(),
                        offset=message.offset(),
                        error=str(dlq_error),
                    )

                    raise

                try:
                    consumer.commit(
                        message=message,
                        asynchronous=False,
                    )

                except Exception as commit_error:
                    metrics.processing_failures += 1

                    log_event(
                        "dlq_source_commit_failed",
                        level=logging.ERROR,
                        failure_category="kafka_commit",
                        topic=message.topic(),
                        partition=message.partition(),
                        offset=message.offset(),
                        error=str(commit_error),
                    )

                    raise

                metrics.dlq_records += 1

                log_event(
                    "dlq_record_published_and_committed",
                    topic=message.topic(),
                    partition=message.partition(),
                    offset=message.offset(),
                )

                if crash_after_commit:
                    metrics.processing_failures += 1

                    log_event(
                        "processing_failed",
                        level=logging.ERROR,
                        failure_category="failure_injection",
                        stage="after_dlq_commit",
                    )

                    raise RuntimeError(
                        "Crash after commit"
                    )

                continue

            metrics.valid_records += 1

            try:
                row = normalize_event(
                    event,
                    kafka_topic=message.topic(),
                    kafka_partition=message.partition(),
                    kafka_offset=message.offset(),
                    ingested_at=datetime.now(timezone.utc),
                )

                batch.add(
                    row,
                    topic=message.topic(),
                    partition=message.partition(),
                    offset=message.offset(),
                )

            except Exception as error:
                metrics.processing_failures += 1

                log_event(
                    "processing_failed",
                    level=logging.ERROR,
                    failure_category="normalization_or_batch",
                    event_id=event.event_id,
                    order_id=event.order_id,
                    event_type=event.event_type,
                    partition=message.partition(),
                    offset=message.offset(),
                    error=str(error),
                )

                raise

            if crash_after_processing:
                metrics.processing_failures += 1

                log_event(
                    "processing_failed",
                    level=logging.ERROR,
                    failure_category="failure_injection",
                    stage="after_processing",
                    event_id=event.event_id,
                    order_id=event.order_id,
                    partition=message.partition(),
                    offset=message.offset(),
                )

                raise RuntimeError(
                    "Crash after processing"
                )

            if batch.should_flush():
                committed = flush_batch(
                    consumer,
                    batch,
                    crash_after_publish_before_commit=(
                        crash_after_publish_before_commit
                    ),
                    metrics=metrics,
                )

                if committed and crash_after_commit:
                    metrics.processing_failures += 1

                    log_event(
                        "processing_failed",
                        level=logging.ERROR,
                        failure_category="failure_injection",
                        stage="after_commit",
                    )

                    raise RuntimeError(
                        "Crash after commit"
                    )

    except KeyboardInterrupt:
        log_event(
            "consumer_interrupted",
            client_id=client_id,
        )

    finally:
        shutting_down = True

        consumer.close()

        log_metrics(metrics)

        log_event(
            "consumer_closed",
            client_id=client_id,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--client-id",
        type=str,
        default="orders-consumer-1",
    )

    parser.add_argument(
        "--group-id",
        type=str,
        default="sprint4-consumer-group",
    )

    parser.add_argument(
        "--crash-after-processing",
        action="store_true",
    )

    parser.add_argument(
        "--crash-before-processing",
        action="store_true",
    )

    parser.add_argument(
        "--crash-after-commit",
        action="store_true",
    )

    parser.add_argument(
        "--crash-after-publish-before-commit",
        action="store_true",
    )

    args = parser.parse_args()

    run_consumer(
        client_id=args.client_id,
        group_id=args.group_id,
        crash_after_processing=args.crash_after_processing,
        crash_before_processing=args.crash_before_processing,
        crash_after_commit=args.crash_after_commit,
        crash_after_publish_before_commit=(
            args.crash_after_publish_before_commit
        ),
    )