from datetime import UTC, datetime, timedelta

from dashboard.data import load_dashboard_data
from producer.generator import generate_events
from storage.parquet_sink import (
    normalize_event,
    publish_rows,
)


def test_dashboard_data_uses_existing_analytics(
    tmp_path,
):
    events = generate_events(
        event_count=10,
        seed=17,
    )

    ingested_at = datetime(
        2026,
        8,
        28,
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

    data = load_dashboard_data(
        bronze_root=bronze_root,
    )

    assert data["metrics"] == {
        "total_orders": 4,
        "paid_orders": 2,
        "cancelled_orders": 2,
        "shipped_orders": 2,
        "payment_completion_rate": 0.5,
        "cancellation_rate": 0.5,
        "avg_creation_to_payment_seconds": 1.0,
        "avg_creation_to_shipment_seconds": 2.0,
    }

    assert data["duplicates"] == {
        "raw_count": 10,
        "unique_event_count": 10,
        "duplicate_count": 0,
    }

    assert data["anomalies"] == []

    assert data["quality"]["overall_status"] == "PASS"

    assert data["quality"]["summary"] == {
        "total_checks": 9,
        "passed": 9,
        "warnings": 0,
        "failed": 0,
    }

    assert sum(
        row["event_count"]
        for row in data["schema_versions"]
    ) == 10


def test_dashboard_data_can_be_filtered_by_event_date(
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

    all_events = (
        first_day_events
        + second_day_events
    )

    ingested_at = datetime(
        2026,
        8,
        28,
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
        for offset, event in enumerate(all_events)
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

    all_dates = load_dashboard_data(
        bronze_root=bronze_root,
    )

    first_day = load_dashboard_data(
        bronze_root=bronze_root,
        event_date=first_day_events[0].occurred_at.date(),
    )

    second_day = load_dashboard_data(
        bronze_root=bronze_root,
        event_date=second_day_events[0].occurred_at.date(),
    )

    assert all_dates["duplicates"]["raw_count"] == 20

    assert first_day["duplicates"]["raw_count"] == 10
    assert second_day["duplicates"]["raw_count"] == 10

    assert (
        sum(
            row["event_count"]
            for row in first_day["schema_versions"]
        )
        == 10
    )

    assert (
        sum(
            row["event_count"]
            for row in second_day["schema_versions"]
        )
        == 10
    )