from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

from src.curated.dedup import (
    create_deduplicated_views,
)
from src.producer.generator import generate_events
from src.storage.parquet_sink import (
    normalize_event,
    publish_rows,
)


def test_order_lifecycle_reconstruction(
    tmp_path,
):
    events = generate_events(
        event_count=10,
        seed=17,
    )

    ingested_at = datetime(
        2026,
        8,
        26,
        12,
        0,
        tzinfo=UTC,
    )

    rows = [
        normalize_event(
            event,
            kafka_topic="orders.events.v1",
            kafka_partition=0,
            kafka_offset=offset,
            ingested_at=ingested_at,
        )
        for offset, event in enumerate(events)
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

    lifecycle_sql = Path(
        "sql/order_lifecycle.sql"
    ).read_text()

    connection.execute(lifecycle_sql)

    lifecycle_rows = connection.execute(
        """
        SELECT
            order_id,
            created_at,
            paid_at,
            cancelled_at,
            shipped_at,
            created_event_count,
            payment_event_count,
            cancelled_event_count,
            shipped_event_count
        FROM order_lifecycle
        ORDER BY order_id
        """
    ).fetchall()

    assert len(lifecycle_rows) == 4

    first_order = lifecycle_rows[0]

    assert first_order[0] == "order-17-000001"
    assert first_order[1] == datetime(
        2026,
        1,
        1,
        12,
        0,
        0,
        tzinfo=UTC,
    )
    assert first_order[2] is None
    assert first_order[3] == datetime(
        2026,
        1,
        1,
        12,
        0,
        1,
        tzinfo=UTC,
    )
    assert first_order[4] is None

    assert first_order[5:] == (
        1,
        0,
        1,
        0,
    )

    second_order = lifecycle_rows[1]

    assert second_order[0] == "order-17-000002"
    assert second_order[2] == datetime(
        2026,
        1,
        1,
        12,
        0,
        3,
        tzinfo=UTC,
    )
    assert second_order[3] is None
    assert second_order[4] == datetime(
        2026,
        1,
        1,
        12,
        0,
        4,
        tzinfo=UTC,
    )

    assert second_order[5:] == (
        1,
        1,
        0,
        1,
    )
    metrics_sql = Path(
    "sql/order_metrics.sql"
).read_text()

    connection.execute(metrics_sql)

    metrics = connection.execute(
        """
        SELECT
            total_orders,
            paid_orders,
            cancelled_orders,
            shipped_orders,
            payment_completion_rate,
            cancellation_rate,
            avg_creation_to_payment_seconds,
            avg_creation_to_shipment_seconds
        FROM order_metrics
        """
    ).fetchone()

    assert metrics == (
        4,
        2,
        2,
        2,
        0.5,
        0.5,
        1.0,
        2.0,
    )

    sequence_sql = Path(
        "sql/order_event_sequence.sql"
    ).read_text()

    connection.execute(sequence_sql)

    anomalies_sql = Path(
        "sql/order_anomalies.sql"
    ).read_text()

    connection.execute(anomalies_sql)

    anomaly_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM order_anomalies
        """
    ).fetchone()[0]

    assert anomaly_count == 0

    connection.close()




def test_anomaly_detection_finds_shipment_without_payment():
    connection = duckdb.connect()

    connection.execute(
        """
        CREATE VIEW curated_order_events AS

        SELECT *
        FROM (
            VALUES
                (
                    'event-1',
                    'order-test-1',
                    'order_created',
                    TIMESTAMPTZ '2026-01-01 12:00:00+00',
                    TIMESTAMPTZ '2026-01-01 12:00:10+00',
                    0,
                    1
                ),
                (
                    'event-2',
                    'order-test-1',
                    'order_shipped',
                    TIMESTAMPTZ '2026-01-01 12:00:01+00',
                    TIMESTAMPTZ '2026-01-01 12:00:11+00',
                    0,
                    2
                )
        ) AS events(
            event_id,
            order_id,
            event_type,
            occurred_at,
            ingested_at,
            kafka_partition,
            kafka_offset
        )
        """
    )

    sequence_sql = Path(
        "sql/order_event_sequence.sql"
    ).read_text()

    connection.execute(sequence_sql)

    anomalies_sql = Path(
        "sql/order_anomalies.sql"
    ).read_text()

    connection.execute(anomalies_sql)

    anomalies = connection.execute(
        """
        SELECT
            order_id,
            event_type,
            anomaly_type
        FROM order_anomalies
        """
    ).fetchall()

    assert anomalies == [
        (
            "order-test-1",
            "order_shipped",
            "shipment_without_prior_payment",
        )
    ]

    connection.close()


def test_analytics_reads_multiple_date_partitions(
    tmp_path,
):
    day_one_events = generate_events(
        event_count=3,
        seed=201,
    )

    day_two_events = generate_events(
        event_count=3,
        seed=202,
    )

    day_two_events = [
        event.model_copy(
            update={
                "occurred_at": (
                    event.occurred_at
                    + timedelta(days=1)
                )
            }
        )
        for event in day_two_events
    ]

    ingested_at = datetime(
        2026,
        8,
        26,
        12,
        0,
        tzinfo=UTC,
    )

    day_one_rows = [
        normalize_event(
            event,
            kafka_topic="orders.events.v1",
            kafka_partition=0,
            kafka_offset=offset,
            ingested_at=ingested_at,
        )
        for offset, event in enumerate(
            day_one_events
        )
    ]

    day_two_rows = [
        normalize_event(
            event,
            kafka_topic="orders.events.v1",
            kafka_partition=1,
            kafka_offset=offset,
            ingested_at=ingested_at,
        )
        for offset, event in enumerate(
            day_two_events,
            start=100,
        )
    ]

    publish_rows(
        day_one_rows,
        data_dir=tmp_path,
    )

    publish_rows(
        day_two_rows,
        data_dir=tmp_path,
    )

    partition_dirs = sorted(
        path.name
        for path in (
            tmp_path
            / "bronze"
            / "order_events"
        ).iterdir()
        if path.is_dir()
    )

    assert partition_dirs == [
        "event_date=2026-01-01",
        "event_date=2026-01-02",
    ]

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

    all_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM curated_order_events
        """
    ).fetchone()[0]

    day_two_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM curated_order_events
        WHERE event_date = DATE '2026-01-02'
        """
    ).fetchone()[0]

    assert all_count == 6
    assert day_two_count == 3

    connection.close()



def test_demo_queries_run_on_regenerated_data(
    tmp_path,
):
    events = generate_events(
        event_count=10,
        seed=17,
    )

    ingested_at = datetime(
        2026,
        8,
        26,
        12,
        0,
        tzinfo=UTC,
    )

    rows = [
        normalize_event(
            event,
            kafka_topic="orders.events.v1",
            kafka_partition=0,
            kafka_offset=offset,
            ingested_at=ingested_at,
        )
        for offset, event in enumerate(events)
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

    connection.execute(
        Path("sql/order_lifecycle.sql").read_text()
    )

    connection.execute(
        Path("sql/order_metrics.sql").read_text()
    )

    connection.execute(
        Path("sql/order_event_sequence.sql").read_text()
    )

    connection.execute(
        Path("sql/order_anomalies.sql").read_text()
    )

    demo_sql = Path(
        "sql/demo_queries.sql"
    ).read_text()

    connection.execute(demo_sql)

    connection.close()