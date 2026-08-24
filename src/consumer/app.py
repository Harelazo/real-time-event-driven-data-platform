from confluent_kafka import Consumer
import argparse
import json


TOPIC = "orders.events.v1"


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

    event = json.loads(message.value())

    print(
        f"consumer={client_id} "
        f"topic={message.topic()} "
        f"partition={message.partition()} "
        f"offset={message.offset()} "
        f"key={key} "
        f"event_id={event['event_id']} "
        f"event_type={event['event_type']} "
        f"order_id={event['order_id']}"
    )


def run_consumer(client_id: str, group_id: str, crash_after_processing: bool, crash_before_processing: bool, crash_after_commit: bool):
    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": group_id,
        "client.id": client_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    })

    consumer.subscribe(
        [TOPIC],
        on_assign=on_assign,
        on_revoke=on_revoke,
    )

    print(f"Consumer started: {client_id}")

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                print(f"Consumer error: {message.error()}")
                continue
            if crash_before_processing:
                raise RuntimeError("Crash before processing")

            process_message(message, client_id)

            if crash_after_processing:
                raise RuntimeError("Crash after processing")

            consumer.commit(message=message, asynchronous=False)

            if crash_after_commit:
                raise RuntimeError("Crash after commit")
                
    except KeyboardInterrupt:
        print(f"\nConsumer interrupted: {client_id}")

    finally:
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
    args = parser.parse_args()

    run_consumer(
        client_id=args.client_id,
        group_id=args.group_id,
        crash_after_processing=args.crash_after_processing,
        crash_before_processing=args.crash_before_processing,
        crash_after_commit=args.crash_after_commit,
    )