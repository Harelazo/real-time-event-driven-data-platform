import argparse
import json
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer, TopicPartition
from pydantic import ValidationError

from consumer.batch import MicroBatch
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
    print(f"Assigned partitions: {format_partitions(partitions)}")


def on_revoke(consumer, partitions):
    print(f"Revoked partitions: {format_partitions(partitions)}")


def process_message(message, client_id: str):
    key = (
        message.key().decode("utf-8")
        if message.key() is not None
        else None
    )

    event = event_adapter.validate_json(message.value())

    print(
        f"consumer={client_id} "
        f"topic={message.topic()} "
        f"partition={message.partition()} "
        f"offset={message.offset()} "
        f"key={key} "
        f"event_id={event.event_id} "
        f"event_type={event.event_type} "
        f"order_id={event.order_id}"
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
) -> bool:
    if batch.is_empty():
        return False

    rows = batch.rows()
    next_offsets = batch.next_offsets()

    published_files = publish_rows(rows)

    if crash_after_publish_before_commit:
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

    consumer.commit(
        offsets=offsets_to_commit,
        asynchronous=False,
    )

    batch.clear()

    committed_positions = ", ".join(
        f"{offset.topic}[{offset.partition}]={offset.offset}"
        for offset in offsets_to_commit
    )

    print(
        f"Batch published and committed: "
        f"records={len(rows)} "
        f"files={len(published_files)} "
        f"positions={committed_positions}"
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
            print("Rebalance detected: flushing pending batch")

            flush_batch(
                consumer,
                batch,
                crash_after_publish_before_commit=(
                    crash_after_publish_before_commit
                ),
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

    print(f"Consumer started: {client_id}")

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
                    )

                    if committed and crash_after_commit:
                        raise RuntimeError("Crash after commit")

                continue

            if message.error():
                print(f"Consumer error: {message.error()}")
                continue

            if crash_before_processing:
                raise RuntimeError("Crash before processing")

            try:
                event = process_message(
                    message,
                    client_id,
                )

            except ValidationError as error:
                if not batch.is_empty():
                    committed = flush_batch(
                        consumer,
                        batch,
                        crash_after_publish_before_commit=(
                            crash_after_publish_before_commit
                        ),
                    )

                    if committed and crash_after_commit:
                        raise RuntimeError("Crash after commit")

                dlq_record = build_dlq_record(
                    message,
                    error,
                )

                publish_to_dlq(
                    producer,
                    dlq_record,
                )

                consumer.commit(
                    message=message,
                    asynchronous=False,
                )

                print(
                    f"DLQ record published and source committed: "
                    f"partition={message.partition()} "
                    f"offset={message.offset()}"
                )

                if crash_after_commit:
                    raise RuntimeError("Crash after commit")

                continue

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

            if crash_after_processing:
                raise RuntimeError("Crash after processing")

            if batch.should_flush():
                committed = flush_batch(
                    consumer,
                    batch,
                    crash_after_publish_before_commit=(
                        crash_after_publish_before_commit
                    ),
                )

                if committed and crash_after_commit:
                    raise RuntimeError("Crash after commit")

    except KeyboardInterrupt:
        print(f"\nConsumer interrupted: {client_id}")

    finally:
        shutting_down = True
        consumer.close()
        print(f"Consumer closed: {client_id}")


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