from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb

from backfill.rebuild import rebuild_downstream_views
from producer.generator import generate_events
from storage.parquet_sink import (
    normalize_event,
    publish_rows,
)


def snapshot_bronze(
    bronze_root: Path,
) -> dict[str, bytes]:
    return {
        str(path.relative_to(bronze_root)): path.read_bytes()
        for path in sorted(
            bronze_root.rglob("*.parquet")
        )
    }


def test_rebuild_is_deterministic_and_keeps_bronze_immutable(
    tmp_path,
):
    events = generate_events(
        event_count=10,
        seed=17,
    )

    ingested_at = datetime(
        2026,
        8,
        27,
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

    bronze_root = (
        tmp_path
        / "bronze"
        / "order_events"
    )

    bronze_before = snapshot_bronze(
        bronze_root
    )

    connection = duckdb.connect()

    rebuild_downstream_views(
        connection,
        bronze_root=bronze_root,
    )

    first_curated = connection.execute(
        """
        SELECT
            event_id,
            order_id,
            event_type,
            occurred_at
        FROM curated_order_events
        ORDER BY event_id
        """
    ).fetchall()

    first_lifecycle = connection.execute(
        """
        SELECT
            order_id,
            created_at,
            paid_at,
            cancelled_at,
            shipped_at
        FROM order_lifecycle
        ORDER BY order_id
        """
    ).fetchall()

    first_metrics = connection.execute(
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

    first_anomalies = connection.execute(
        """
        SELECT
            order_id,
            event_id,
            event_type,
            anomaly_type
        FROM order_anomalies
        ORDER BY order_id, event_id
        """
    ).fetchall()

    rebuild_downstream_views(
        connection,
        bronze_root=bronze_root,
    )

    second_curated = connection.execute(
        """
        SELECT
            event_id,
            order_id,
            event_type,
            occurred_at
        FROM curated_order_events
        ORDER BY event_id
        """
    ).fetchall()

    second_lifecycle = connection.execute(
        """
        SELECT
            order_id,
            created_at,
            paid_at,
            cancelled_at,
            shipped_at
        FROM order_lifecycle
        ORDER BY order_id
        """
    ).fetchall()

    second_metrics = connection.execute(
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

    second_anomalies = connection.execute(
        """
        SELECT
            order_id,
            event_id,
            event_type,
            anomaly_type
        FROM order_anomalies
        ORDER BY order_id, event_id
        """
    ).fetchall()

    bronze_after = snapshot_bronze(
        bronze_root
    )

    assert first_curated == second_curated
    assert first_lifecycle == second_lifecycle
    assert first_metrics == second_metrics
    assert first_anomalies == second_anomalies

    assert len(first_curated) == 10

    assert first_metrics == (
        4,
        2,
        2,
        2,
        0.5,
        0.5,
        1.0,
        2.0,
    )

    assert first_anomalies == []

    assert bronze_before == bronze_after

    connection.close()

def test_rebuild_can_be_bounded_to_one_event_date(
    tmp_path,
):
    first_day_events = generate_events(
        event_count=10,
        seed=17,
    )

    second_day_events = [
        event.model_copy(
            update={
                "occurred_at": (
                    event.occurred_at
                    + timedelta(days=1)
                )
            }
        )
        for event in generate_events(
            event_count=10,
            seed=18,
        )
    ]

    first_day_rows = [
        normalize_event(
            event,
            kafka_topic="orders.events.v1",
            kafka_partition=0,
            kafka_offset=offset,
            ingested_at=datetime(
                2026,
                1,
                1,
                12,
                0,
                tzinfo=UTC,
            ),
        )
        for offset, event in enumerate(first_day_events)
    ]

    second_day_rows = [
        normalize_event(
            event,
            kafka_topic="orders.events.v1",
            kafka_partition=0,
            kafka_offset=100 + offset,
            ingested_at=datetime(
                2026,
                1,
                2,
                12,
                0,
                tzinfo=UTC,
            ),
        )
        for offset, event in enumerate(second_day_events)
    ]

    publish_rows(
        first_day_rows,
        data_dir=tmp_path,
    )

    publish_rows(
        second_day_rows,
        data_dir=tmp_path,
    )

    bronze_root = (
        tmp_path
        / "bronze"
        / "order_events"
    )

    connection = duckdb.connect()

    rebuild_downstream_views(
        connection,
        bronze_root=bronze_root,
        event_date=date(2026, 1, 1),
    )

    rebuilt_event_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM curated_order_events
        """
    ).fetchone()[0]

    rebuilt_order_ids = {
        row[0]
        for row in connection.execute(
            """
            SELECT DISTINCT order_id
            FROM curated_order_events
            """
        ).fetchall()
    }

    assert rebuilt_event_count == 10

    assert all(
        order_id.startswith("order-17-")
        for order_id in rebuilt_order_ids
    )

    assert not any(
        order_id.startswith("order-18-")
        for order_id in rebuilt_order_ids
    )

    connection.close()