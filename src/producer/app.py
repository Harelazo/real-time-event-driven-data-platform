#   python -m src.producer.app --event-count 5 --seed 99 --generation-rate 10

from confluent_kafka import Producer
from time import sleep
import argparse
from producer.generator import generate_events

def run_producer(
    event_count: int,
    seed: int,
    generation_rate: float,
):
    if generation_rate < 0:
        raise ValueError("generation_rate must be non-negative")
    events = generate_events(event_count= event_count, seed= seed)

    producer = Producer({
        "bootstrap.servers": "localhost:9092",
        "acks": "all",
    })

    delivery_errors = []
    delivered_count = 0
    def delivery_report(err, msg):
        nonlocal delivered_count

        if err is not None:
            delivery_errors.append(err)
            print(f"Delivery failed: {err}")
        else:
            delivered_count += 1

    delay_seconds = (
        1 / generation_rate
        if generation_rate > 0
        else 0
)
    try:
        for event in events:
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
        print("\nProducer interrupted by user")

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
    print(f"Successfully delivered {delivered_count} events")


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

    args = parser.parse_args()

    run_producer(
        event_count=args.event_count,
        seed=args.seed,
        generation_rate=args.generation_rate,
    )