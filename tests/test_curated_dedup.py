from datetime import UTC, datetime, timedelta

import duckdb

from src.curated.dedup import (
    create_deduplicated_views,
    get_duplicate_metrics,
)
from src.producer.generator import generate_events
from src.storage.parquet_sink import (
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