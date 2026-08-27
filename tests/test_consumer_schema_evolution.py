import json
import logging
from consumer import app as consumer_app
from producer.generator import generate_events


class FakeMessage:
    def __init__(
        self,
        *,
        value: bytes,
        offset: int,
        partition: int = 0,
        topic: str = "orders.events.v1",
        key: bytes | None = None,
    ):
        self._value = value
        self._offset = offset
        self._partition = partition
        self._topic = topic
        self._key = key

    def value(self):
        return self._value

    def offset(self):
        return self._offset

    def partition(self):
        return self._partition

    def topic(self):
        return self._topic

    def key(self):
        return self._key

    def error(self):
        return None


class FakeConsumer:
    def __init__(self, messages):
        self._messages = list(messages)
        self.commits = []
        self.closed = False

    def subscribe(
        self,
        topics,
        on_assign=None,
        on_revoke=None,
    ):
        self.topics = topics
        self.on_assign = on_assign
        self.on_revoke = on_revoke

    def poll(self, timeout):
        if self._messages:
            return self._messages.pop(0)

        raise KeyboardInterrupt

    def commit(
        self,
        *,
        offsets=None,
        message=None,
        asynchronous=False,
    ):
        self.commits.append(
            {
                "offsets": offsets,
                "message": message,
                "asynchronous": asynchronous,
            }
        )

    def close(self):
        self.closed = True


class FakeProducer:
    def __init__(self):
        self.produced = []

    def produce(
        self,
        *,
        topic,
        value,
        on_delivery,
    ):
        self.produced.append(
            {
                "topic": topic,
                "value": value,
            }
        )

        on_delivery(
            None,
            object(),
        )

    def flush(self):
        return 0


def test_consumer_accepts_mixed_v1_v2_stream(
    monkeypatch,
):
    v1_event = generate_events(
        event_count=1,
        seed=701,
        order_created_version=1,
    )[0]

    v2_event = generate_events(
        event_count=1,
        seed=702,
        order_created_version=2,
    )[0]

    messages = [
        FakeMessage(
            value=v1_event.model_dump_json().encode(
                "utf-8"
            ),
            offset=10,
        ),
        FakeMessage(
            value=v2_event.model_dump_json().encode(
                "utf-8"
            ),
            offset=11,
        ),
    ]

    fake_consumer = FakeConsumer(messages)
    fake_producer = FakeProducer()

    published_rows = []

    def fake_publish_rows(rows):
        published_rows.extend(rows)
        return ["fake.parquet"]

    monkeypatch.setattr(
        consumer_app,
        "Consumer",
        lambda config: fake_consumer,
    )

    monkeypatch.setattr(
        consumer_app,
        "Producer",
        lambda config: fake_producer,
    )

    monkeypatch.setattr(
        consumer_app,
        "publish_rows",
        fake_publish_rows,
    )

    monkeypatch.setattr(
        consumer_app,
        "MAX_BATCH_RECORDS",
        2,
    )

    consumer_app.run_consumer(
        client_id="schema-test-consumer",
        group_id="schema-test-group",
        crash_after_processing=False,
        crash_before_processing=False,
        crash_after_commit=False,
        crash_after_publish_before_commit=False,
    )

    assert len(published_rows) == 2

    assert [
        row["schema_version"]
        for row in published_rows
    ] == [
        1,
        2,
    ]

    assert published_rows[0][
        "sales_channel"
    ] is None

    assert published_rows[1][
        "sales_channel"
    ] == v2_event.payload.sales_channel

    assert len(fake_consumer.commits) == 1

    committed_offsets = (
        fake_consumer.commits[0]["offsets"]
    )

    assert len(committed_offsets) == 1
    assert committed_offsets[0].offset == 12

    assert fake_consumer.closed

def test_unsupported_future_version_goes_to_dlq(
    monkeypatch,
    caplog,
):
    event = generate_events(
        event_count=1,
        seed=703,
        order_created_version=1,
    )[0]

    raw_event = event.model_dump(
        mode="json"
    )

    raw_event["schema_version"] = 3

    invalid_payload = json.dumps(
        raw_event
    ).encode("utf-8")

    message = FakeMessage(
        value=invalid_payload,
        offset=25,
    )

    fake_consumer = FakeConsumer(
        [message]
    )

    fake_producer = FakeProducer()

    def fail_if_rows_are_published(rows):
        raise AssertionError(
            "Unsupported event must not reach Parquet"
        )

    monkeypatch.setattr(
        consumer_app,
        "Consumer",
        lambda config: fake_consumer,
    )

    monkeypatch.setattr(
        consumer_app,
        "Producer",
        lambda config: fake_producer,
    )

    monkeypatch.setattr(
        consumer_app,
        "publish_rows",
        fail_if_rows_are_published,
    )

    with caplog.at_level(
        logging.INFO,
        logger="event_consumer",
    ):
        consumer_app.run_consumer(
            client_id="schema-test-consumer",
            group_id="schema-test-group",
            crash_after_processing=False,
            crash_before_processing=False,
            crash_after_commit=False,
            crash_after_publish_before_commit=False,
        )

    assert len(fake_producer.produced) == 1

    produced_record = (
        fake_producer.produced[0]
    )

    assert (
        produced_record["topic"]
        == consumer_app.DLQ_TOPIC
    )

    dlq_record = json.loads(
        produced_record["value"].decode(
            "utf-8"
        )
    )

    original_payload = json.loads(
        dlq_record["original_payload"]
    )

    assert original_payload[
        "schema_version"
    ] == 3

    assert dlq_record[
        "source_topic"
    ] == "orders.events.v1"

    assert dlq_record[
        "source_partition"
    ] == 0

    assert dlq_record[
        "source_offset"
    ] == 25

    assert len(fake_consumer.commits) == 1

    assert (
        fake_consumer.commits[0]["message"]
        is message
    )

    assert fake_consumer.closed

    log_records = [
        json.loads(record.getMessage())
        for record in caplog.records
    ]

    invalid_log = next(
        record
        for record in log_records
        if record["event"] == "event_invalid"
    )

    assert (
        invalid_log["failure_category"]
        == "validation"
    )

    assert invalid_log["partition"] == 0
    assert invalid_log["offset"] == 25

    dlq_log = next(
        record
        for record in log_records
        if record["event"]
        == "dlq_record_published_and_committed"
    )

    assert dlq_log["partition"] == 0
    assert dlq_log["offset"] == 25

    metrics_log = next(
        record
        for record in log_records
        if record["event"] == "consumer_metrics"
    )

    assert metrics_log[
        "consumed_records"
    ] == 1

    assert metrics_log[
        "valid_records"
    ] == 0

    assert metrics_log[
        "invalid_records"
    ] == 1

    assert metrics_log[
        "dlq_records"
    ] == 1

    assert metrics_log[
        "rows_written"
    ] == 0

    assert metrics_log[
        "processing_failures"
    ] == 0
    
    def fail_if_rows_are_published(rows):
        raise AssertionError(
            "Unsupported event must not reach Parquet"
        )

    monkeypatch.setattr(
        consumer_app,
        "Consumer",
        lambda config: fake_consumer,
    )

    monkeypatch.setattr(
        consumer_app,
        "Producer",
        lambda config: fake_producer,
    )

    monkeypatch.setattr(
        consumer_app,
        "publish_rows",
        fail_if_rows_are_published,
    )

    consumer_app.run_consumer(
        client_id="schema-test-consumer",
        group_id="schema-test-group",
        crash_after_processing=False,
        crash_before_processing=False,
        crash_after_commit=False,
        crash_after_publish_before_commit=False,
    )

    assert len(fake_producer.produced) == 1

    produced_record = (
        fake_producer.produced[0]
    )

    assert (
        produced_record["topic"]
        == consumer_app.DLQ_TOPIC
    )

    dlq_record = json.loads(
        produced_record["value"].decode(
            "utf-8"
        )
    )

    original_payload = json.loads(
        dlq_record["original_payload"]
    )

    assert original_payload[
        "schema_version"
    ] == 3

    assert dlq_record[
        "source_topic"
    ] == "orders.events.v1"

    assert dlq_record[
        "source_partition"
    ] == 0

    assert dlq_record[
        "source_offset"
    ] == 25

    assert len(fake_consumer.commits) == 1

    assert (
        fake_consumer.commits[0]["message"]
        is message
    )

    assert fake_consumer.closed