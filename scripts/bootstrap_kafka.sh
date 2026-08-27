#!/usr/bin/env bash

set -euo pipefail

BROKER_SERVICE="broker"
BOOTSTRAP_SERVER="localhost:9092"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

echo "Starting Kafka..."
docker compose up -d "${BROKER_SERVICE}"

echo "Waiting for Kafka to become ready..."

until docker compose exec -T "${BROKER_SERVICE}" \
    "${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --list >/dev/null 2>&1
do
    sleep 1
done

echo "Kafka is ready."

echo "Creating orders.events.v1..."

docker compose exec -T "${BROKER_SERVICE}" \
    "${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create \
    --if-not-exists \
    --topic orders.events.v1 \
    --partitions 3 \
    --replication-factor 1

echo "Creating orders.events.dlq.v1..."

docker compose exec -T "${BROKER_SERVICE}" \
    "${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create \
    --if-not-exists \
    --topic orders.events.dlq.v1 \
    --partitions 1 \
    --replication-factor 1

echo
echo "Kafka topics are ready."
echo

docker compose exec -T "${BROKER_SERVICE}" \
    "${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --describe \
    --topic orders.events.v1

docker compose exec -T "${BROKER_SERVICE}" \
    "${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --describe \
    --topic orders.events.dlq.v1