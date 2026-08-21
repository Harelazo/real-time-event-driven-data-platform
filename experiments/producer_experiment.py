from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092"
})

producer.produce(
    topic="orders.events.v1",
    key="order-101",
    value="created",
)

producer.produce(
    topic="orders.events.v1",
    key="order-102",
    value="created",
)

producer.produce(
    topic="orders.events.v1",
    key="order-101",
    value="paid",
)

producer.flush()