from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from contracts.events import (
    EVENT,
    OrderCancelledEvent,
    OrderCreatedEvent,
    OrderCreatedEventV2,
    OrderShippedEvent,
    PaymentCompletedEvent,
)


PARQUET_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("schema_version", pa.int16(), nullable=False),
        pa.field(
            "occurred_at",
            pa.timestamp("us", tz="UTC"),
            nullable=False,
        ),
        pa.field("order_id", pa.string(), nullable=False),

        pa.field("customer_id", pa.string()),
        pa.field("amount", pa.decimal128(12, 2)),
        pa.field("currency", pa.string()),
        pa.field("item_count", pa.int32()),
        pa.field("sales_channel", pa.string()),

        pa.field("payment_method", pa.string()),
        pa.field("transaction_id", pa.string()),

        pa.field("reason", pa.string()),

        pa.field("carrier", pa.string()),
        pa.field("tracking_id", pa.string()),

        pa.field("kafka_topic", pa.string(), nullable=False),
        pa.field("kafka_partition", pa.int32(), nullable=False),
        pa.field("kafka_offset", pa.int64(), nullable=False),
        pa.field(
            "ingested_at",
            pa.timestamp("us", tz="UTC"),
            nullable=False,
        ),

        pa.field("event_date", pa.date32(), nullable=False),
    ]
)


def normalize_event(
    event: EVENT,
    *,
    kafka_topic: str,
    kafka_partition: int,
    kafka_offset: int,
    ingested_at: datetime,
) -> dict[str, object]:
    row = {
        "event_id": str(event.event_id),
        "event_type": event.event_type,
        "schema_version": event.schema_version,
        "occurred_at": event.occurred_at,
        "order_id": event.order_id,

        "customer_id": None,
        "amount": None,
        "currency": None,
        "item_count": None,
        "sales_channel": None,

        "payment_method": None,
        "transaction_id": None,

        "reason": None,

        "carrier": None,
        "tracking_id": None,

        "kafka_topic": kafka_topic,
        "kafka_partition": kafka_partition,
        "kafka_offset": kafka_offset,
        "ingested_at": ingested_at,

        "event_date": event.occurred_at.date(),
    }

    if isinstance(
        event,
        (OrderCreatedEvent, OrderCreatedEventV2),
    ):
        row["customer_id"] = event.payload.customer_id
        row["amount"] = event.payload.amount
        row["currency"] = event.payload.currency
        row["item_count"] = event.payload.item_count

        if isinstance(event, OrderCreatedEventV2):
            row["sales_channel"] = event.payload.sales_channel

    elif isinstance(event, PaymentCompletedEvent):
        row["payment_method"] = event.payload.payment_method
        row["transaction_id"] = event.payload.transaction_id

    elif isinstance(event, OrderCancelledEvent):
        row["reason"] = event.payload.reason

    elif isinstance(event, OrderShippedEvent):
        row["carrier"] = event.payload.carrier
        row["tracking_id"] = event.payload.tracking_id

    return row


def rows_to_table(
    rows: list[dict[str, object]],
) -> pa.Table:
    return pa.Table.from_pylist(
        rows,
        schema=PARQUET_SCHEMA,
    )


def publish_rows(
    rows: list[dict[str, object]],
    *,
    data_dir: Path = Path("data"),
) -> list[Path]:
    if not rows:
        return []

    rows_by_date: dict[
        date,
        list[dict[str, object]],
    ] = defaultdict(list)

    for row in rows:
        event_date = row["event_date"]

        if not isinstance(event_date, date):
            raise TypeError("event_date must be a date")

        rows_by_date[event_date].append(row)

    temp_dir = data_dir / "temp"
    temp_dir.mkdir(parents=True, exist_ok=True)

    published_files: list[Path] = []

    for event_date, date_rows in rows_by_date.items():
        final_dir = (
            data_dir
            / "bronze"
            / "order_events"
            / f"event_date={event_date.isoformat()}"
        )
        final_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        file_id = uuid4()

        temp_path = (
            temp_dir
            / f"batch_{file_id}.tmp"
        )

        final_path = (
            final_dir
            / f"batch_{file_id}.parquet"
        )

        table = rows_to_table(date_rows)

        try:
            pq.write_table(
                table,
                temp_path,
            )

            temp_path.replace(final_path)

        finally:
            temp_path.unlink(
                missing_ok=True,
            )

        published_files.append(
            final_path
        )

    return published_files