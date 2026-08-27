# PYTHONPATH=src python -m producer.app \
#   --event-count 5 \
#   --seed 99 \
#   --generation-rate 10

import argparse
from time import sleep

from confluent_kafka import Producer

from producer.generator import generate_events


def prepare_events_for_delivery(
    events,
    duplicate_first_event: bool,
):
    delivery_events = list(events)

    if duplicate_first_event and delivery_events:
        delivery_events.insert(
            1,
            delivery_events[0],
        )

    return delivery_events


def run_producer(
    event_count: int,
    seed: int,
    generation_rate: float,
    duplicate_first_event: bool = False,
    order_created_version: int = 1,
):
    if generation_rate < 0:
        raise ValueError(
            "generation_rate must be non-negative"
        )

    events = generate_events(
        event_count=event_count,
        seed=seed,
        order_created_version=order_created_version,
    )

    delivery_events = prepare_events_for_delivery(
        events=events,
        duplicate_first_event=duplicate_first_event,
    )

    if duplicate_first_event and delivery_events:
        duplicated_event = delivery_events[0]

        print(
            "Dirty mode enabled: "
            f"duplicating event_id={duplicated_event.event_id}"
        )

    producer = Producer(
        {
            "bootstrap.servers": "localhost:9092",
            "acks": "all",
        }
    )

    delivery_errors = []
    delivered_count = 0

    def delivery_report(err, msg):
        nonlocal delivered_count

        if err is not None:
            delivery_errors.append(err)

            print(
                f"Delivery failed: {err}"
            )

        else:
            delivered_count += 1

    delay_seconds = (
        1 / generation_rate
        if generation_rate > 0
        else 0
    )

    try:
        for event in delivery_events:
            producer.produce(
                topic="orders.events.v1",
                key=event.order_id,
                value=event.model_dump_json(),
                callback=delivery_report,
            )

            producer.poll(0)

            if delay_seconds > 0:
                sleep(delay_seconds)

    except KeyboardInterrupt:
        print(
            "\nProducer interrupted by user"
        )

    finally:
        remaining = producer.flush()

    if remaining > 0:
        raise RuntimeError(
            f"{remaining} messages were still pending after flush"
        )

    if delivery_errors:
        raise RuntimeError(
            f"{len(delivery_errors)} messages failed delivery"
        )

    print(
        f"Successfully delivered {delivered_count} events"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--event-count",
        type=int,
        default=100,
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42,
    )

    parser.add_argument(
        "--generation-rate",
        type=float,
        default=10,
    )

    parser.add_argument(
        "--duplicate-first-event",
        action="store_true",
    )
    parser.add_argument(
        "--order-created-version",
        type=int,
        choices=[1, 2],
        default=1,
    )

    args = parser.parse_args()

    run_producer(
        event_count=args.event_count,
        seed=args.seed,
        generation_rate=args.generation_rate,
        duplicate_first_event=args.duplicate_first_event,
        order_created_version=args.order_created_version,
    )