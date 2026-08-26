from datetime import UTC, datetime, timedelta

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from src.curated.dedup import (
    create_deduplicated_views,
    get_duplicate_metrics,
)
from src.producer.generator import generate_events
from src.storage.parquet_sink import (
    PARQUET_SCHEMA,
    normalize_event,
    publish_rows,
)


def make_row(
    event,
    *,
    partition: int,
    offset: int,
    ingested_at: datetime,
):
    return normalize_event(
        event,
        kafka_topic="orders.events.v1",
        kafka_partition=partition,
        kafka_offset=offset,
        ingested_at=ingested_at,
    )


def test_curated_view_deduplicates_by_event_id(
    tmp_path,
):
    events = generate_events(
        event_count=3,
        seed=808,
    )

    base_time = datetime(
        2026,
        8,
        26,
        10,
        0,
        tzinfo=UTC,
    )

    event_a = events[0]
    event_b = events[1]
    event_c = events[2]

    rows = [
        make_row(
            event_a,
            partition=0,
            offset=10,
            ingested_at=base_time,
        ),

        # Producer duplicate:
        # same logical event,
        # different Kafka offset.
        make_row(
            event_a,
            partition=0,
            offset=11,
            ingested_at=(
                base_time
                + timedelta(seconds=1)
            ),
        ),

        make_row(
            event_b,
            partition=1,
            offset=20,
            ingested_at=(
                base_time
                + timedelta(seconds=2)
            ),
        ),

        # Replay duplicate:
        # same logical event,
        # same Kafka offset,
        # later processing occurrence.
        make_row(
            event_b,
            partition=1,
            offset=20,
            ingested_at=(
                base_time
                + timedelta(seconds=10)
            ),
        ),

        make_row(
            event_c,
            partition=2,
            offset=30,
            ingested_at=(
                base_time
                + timedelta(seconds=3)
            ),
        ),
    ]

    publish_rows(
        rows,
        data_dir=tmp_path,
    )

    connection = duckdb.connect()

    bronze_glob = str(
        tmp_path
        / "bronze"
        / "order_events"
        / "event_date=*"
        / "*.parquet"
    )

    create_deduplicated_views(
        connection,
        bronze_glob=bronze_glob,
    )

    metrics = get_duplicate_metrics(
        connection
    )

    assert metrics == {
        "raw_count": 5,
        "unique_event_count": 3,
        "duplicate_count": 2,
    }

    curated_rows = connection.execute(
        """
        SELECT
            event_id,
            kafka_partition,
            kafka_offset,
            ingested_at
        FROM curated_order_events
        ORDER BY event_id
        """
    ).fetchall()

    assert len(curated_rows) == 3

    curated_event_ids = {
        row[0]
        for row in curated_rows
    }

    expected_event_ids = {
        str(event.event_id)
        for event in events
    }

    assert curated_event_ids == expected_event_ids

    selected_a = connection.execute(
        """
        SELECT
            kafka_offset
        FROM curated_order_events
        WHERE event_id = ?
        """,
        [str(event_a.event_id)],
    ).fetchone()

    assert selected_a[0] == 10

    selected_b = connection.execute(
        """
        SELECT
            ingested_at
        FROM curated_order_events
        WHERE event_id = ?
        """,
        [str(event_b.event_id)],
    ).fetchone()

    assert selected_b[0] == base_time + timedelta(
        seconds=2
    )

    connection.close()


def test_historical_and_new_parquet_schemas_are_read_together(
    tmp_path,
):
    historical_event = generate_events(
        event_count=1,
        seed=901,
    )[0]

    new_event = generate_events(
        event_count=1,
        seed=902,
    )[0]

    ingested_at = datetime(
        2026,
        8,
        26,
        12,
        0,
        tzinfo=UTC,
    )

    historical_row = make_row(
        historical_event,
        partition=0,
        offset=10,
        ingested_at=ingested_at,
    )

    new_row = make_row(
        new_event,
        partition=0,
        offset=20,
        ingested_at=(
            ingested_at
            + timedelta(seconds=1)
        ),
    )

    new_row["schema_version"] = 2
    new_row["sales_channel"] = "web"

    sales_channel_index = (
        PARQUET_SCHEMA.get_field_index(
            "sales_channel"
        )
    )

    historical_schema = (
        PARQUET_SCHEMA.remove(
            sales_channel_index
        )
    )

    historical_row_without_new_field = {
        key: value
        for key, value in historical_row.items()
        if key != "sales_channel"
    }

    historical_directory = (
        tmp_path
        / "bronze"
        / "order_events"
        / (
            "event_date="
            f"{historical_row['event_date'].isoformat()}"
        )
    )

    historical_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    historical_path = (
        historical_directory
        / "historical.parquet"
    )

    historical_table = pa.Table.from_pylist(
        [historical_row_without_new_field],
        schema=historical_schema,
    )

    pq.write_table(
        historical_table,
        historical_path,
    )

    assert (
        "sales_channel"
        not in pq.ParquetFile(
            historical_path
        ).schema_arrow.names
    )

    publish_rows(
        [new_row],
        data_dir=tmp_path,
    )

    connection = duckdb.connect()

    bronze_glob = str(
        tmp_path
        / "bronze"
        / "order_events"
        / "event_date=*"
        / "*.parquet"
    )

    create_deduplicated_views(
        connection,
        bronze_glob=bronze_glob,
    )

    rows = connection.execute(
        """
        SELECT
            kafka_offset,
            schema_version,
            sales_channel
        FROM curated_order_events
        ORDER BY kafka_offset
        """
    ).fetchall()

    assert rows == [
        (10, 1, None),
        (20, 2, "web"),
    ]

    connection.close()