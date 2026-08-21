from confluent_kafka import Consumer


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "python-consumer-experiment",
    "auto.offset.reset": "latest",
})

consumer.subscribe(["orders.events.v1"])

messages_read = 0

try:
    while messages_read < 3:
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise RuntimeError(message.error())

        key = message.key().decode("utf-8") if message.key() else None
        value = message.value().decode("utf-8")

        print(
            f"partition={message.partition()} "
            f"offset={message.offset()} "
            f"key={key} "
            f"value={value}"
        )

        messages_read += 1

finally:
    consumer.close()