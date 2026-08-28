from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

from quality.runner import (
    check_first_event_is_order_created,
    check_no_shipment_after_cancellation,
    check_shipment_requires_prior_payment,
    run_quality_checks,
)


def create_quality_tables(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    connection.execute(
        """
        CREATE TABLE bronze_order_events (
            event_id VARCHAR,
            order_id VARCHAR,
            event_type VARCHAR,
            schema_version INTEGER,
            occurred_at TIMESTAMPTZ,
            amount DECIMAL(12, 2),
            item_count INTEGER,
            kafka_topic VARCHAR,
            kafka_partition INTEGER,
            kafka_offset BIGINT,
            ingested_at TIMESTAMPTZ,
            event_date DATE
        )
        """
    )

    connection.execute(
        """
        CREATE TABLE curated_order_events (
            event_id VARCHAR,
            order_id VARCHAR,
            event_type VARCHAR,
            occurred_at TIMESTAMPTZ,
            ingested_at TIMESTAMPTZ,
            kafka_partition INTEGER,
            kafka_offset BIGINT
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


def clean_bronze_rows():
    return [
        (
            "event-1",
            "order-1",
            "order_created",
            1,
            datetime(
                2026,
                1,
                1,
                12,
                0,
                tzinfo=UTC,
            ),
            100.00,
            2,
            "orders.events.v1",
            0,
            1,
            datetime(
                2026,
                8,
                28,
                10,
                0,
                tzinfo=UTC,
            ),
            date(2026, 1, 1),
        ),
        (
            "event-2",
            "order-2",
            "order_created",
            2,
            datetime(
                2026,
                1,
                1,
                13,
                0,
                tzinfo=UTC,
            ),
            200.00,
            3,
            "orders.events.v1",
            0,
            2,
            datetime(
                2026,
                8,
                28,
                10,
                0,
                tzinfo=UTC,
            ),
            date(2026, 1, 1),
        ),
        (
            "event-3",
            "order-2",
            "payment_completed",
            1,
            datetime(
                2026,
                1,
                1,
                13,
                0,
                1,
                tzinfo=UTC,
            ),
            None,
            None,
            "orders.events.v1",
            0,
            3,
            datetime(
                2026,
                8,
                28,
                10,
                0,
                tzinfo=UTC,
            ),
            date(2026, 1, 1),
        ),
    ]


def insert_bronze_rows(
    connection: duckdb.DuckDBPyConnection,
    rows,
) -> None:
    connection.executemany(
        """
        INSERT INTO bronze_order_events
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )


def results_by_name(results):
    return {
        result.check_name: result
        for result in results
    }


def test_clean_dataset_passes_expected_checks():
    connection = duckdb.connect()

    create_quality_tables(connection)

    insert_bronze_rows(
        connection,
        clean_bronze_rows(),
    )

    connection.executemany(
        """
        INSERT INTO curated_order_events
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "event-1",
                "order-1",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                1,
            ),
            (
                "event-2",
                "order-2",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    13,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                2,
            ),
            (
                "event-3",
                "order-2",
                "payment_completed",
                datetime(
                    2026,
                    1,
                    1,
                    13,
                    0,
                    1,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                3,
            ),
        ],
    )

    results = results_by_name(
        run_quality_checks(connection)
    )

    assert (
        results[
            "bronze_required_fields"
        ].status
        == "PASS"
    )

    assert (
        results[
            "bronze_supported_schema_versions"
        ].status
        == "PASS"
    )

    assert (
        results[
            "bronze_event_date_consistency"
        ].status
        == "PASS"
    )

    assert (
        results[
            "bronze_order_created_positive_values"
        ].status
        == "PASS"
    )

    assert (
        results[
            "bronze_duplicate_events"
        ].status
        == "PASS"
    )

    assert (
        results[
            "curated_event_id_uniqueness"
        ].status
        == "PASS"
    )

    assert (
        results[
            "lifecycle_first_event_is_order_created"
        ].status
        == "PASS"
    )

    assert (
        results[
            "lifecycle_shipment_requires_prior_payment"
        ].status
        == "PASS"
    )

    assert (
        results[
            "lifecycle_no_shipment_after_cancellation"
        ].status
        == "PASS"
    )

    connection.close()


def test_duplicates_have_different_expectations_by_layer():
    connection = duckdb.connect()

    create_quality_tables(connection)

    rows = clean_bronze_rows()

    insert_bronze_rows(
        connection,
        [
            rows[0],
            rows[0],
            rows[1],
        ],
    )

    connection.executemany(
        """
        INSERT INTO curated_order_events
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "event-1",
                "order-1",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                1,
            ),
            (
                "event-1",
                "order-1",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                2,
            ),
            (
                "event-2",
                "order-2",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    13,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                3,
            ),
        ],
    )

    results = results_by_name(
        run_quality_checks(connection)
    )

    bronze_result = results[
        "bronze_duplicate_events"
    ]

    curated_result = results[
        "curated_event_id_uniqueness"
    ]

    assert bronze_result.status == "WARN"
    assert bronze_result.observed == 1

    assert curated_result.status == "FAIL"
    assert curated_result.observed == 1

    connection.close()


def test_bad_dataset_triggers_named_bronze_checks():
    connection = duckdb.connect()

    create_quality_tables(connection)

    bad_rows = [
        (
            "event-1",
            None,
            "order_created",
            1,
            datetime(
                2026,
                1,
                1,
                12,
                0,
                tzinfo=UTC,
            ),
            100.00,
            2,
            "orders.events.v1",
            0,
            1,
            datetime(
                2026,
                8,
                28,
                10,
                0,
                tzinfo=UTC,
            ),
            date(2026, 1, 1),
        ),
        (
            "event-2",
            "order-2",
            "payment_completed",
            2,
            datetime(
                2026,
                1,
                1,
                12,
                1,
                tzinfo=UTC,
            ),
            None,
            None,
            "orders.events.v1",
            0,
            2,
            datetime(
                2026,
                8,
                28,
                10,
                0,
                tzinfo=UTC,
            ),
            date(2026, 1, 1),
        ),
        (
            "event-3",
            "order-3",
            "order_created",
            1,
            datetime(
                2026,
                1,
                2,
                12,
                0,
                tzinfo=UTC,
            ),
            100.00,
            2,
            "orders.events.v1",
            0,
            3,
            datetime(
                2026,
                8,
                28,
                10,
                0,
                tzinfo=UTC,
            ),
            date(2026, 1, 1),
        ),
        (
            "event-4",
            "order-4",
            "order_created",
            1,
            datetime(
                2026,
                1,
                1,
                14,
                0,
                tzinfo=UTC,
            ),
            -10.00,
            0,
            "orders.events.v1",
            0,
            4,
            datetime(
                2026,
                8,
                28,
                10,
                0,
                tzinfo=UTC,
            ),
            date(2026, 1, 1),
        ),
    ]

    insert_bronze_rows(
        connection,
        bad_rows,
    )

    connection.executemany(
        """
        INSERT INTO curated_order_events
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "event-1",
                "order-1",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                1,
            ),
            (
                "event-2",
                "order-2",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    13,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                2,
            ),
            (
                "event-3",
                "order-3",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    14,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                3,
            ),
            (
                "event-4",
                "order-4",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    15,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                4,
            ),
        ],
    )

    results = results_by_name(
        run_quality_checks(connection)
    )

    required_fields = results[
        "bronze_required_fields"
    ]

    schema_versions = results[
        "bronze_supported_schema_versions"
    ]

    event_dates = results[
        "bronze_event_date_consistency"
    ]

    business_values = results[
        "bronze_order_created_positive_values"
    ]

    assert required_fields.status == "FAIL"
    assert required_fields.observed == 1
    assert "order_id" in required_fields.details

    assert schema_versions.status == "FAIL"
    assert schema_versions.observed == 1

    assert event_dates.status == "FAIL"
    assert event_dates.observed == 1

    assert business_values.status == "FAIL"
    assert business_values.observed == 1

    connection.close()


def test_bad_lifecycle_triggers_named_quality_checks():
    connection = duckdb.connect()

    create_quality_tables(connection)

    connection.executemany(
        """
        INSERT INTO curated_order_events
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "event-1",
                "order-no-created",
                "payment_completed",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    0,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                1,
            ),
            (
                "event-2",
                "order-no-payment",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    1,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                2,
            ),
            (
                "event-3",
                "order-no-payment",
                "order_shipped",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    2,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                3,
            ),
            (
                "event-4",
                "order-cancelled",
                "order_created",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    3,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                4,
            ),
            (
                "event-5",
                "order-cancelled",
                "payment_completed",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    4,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                5,
            ),
            (
                "event-6",
                "order-cancelled",
                "order_cancelled",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    5,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                6,
            ),
            (
                "event-7",
                "order-cancelled",
                "order_shipped",
                datetime(
                    2026,
                    1,
                    1,
                    12,
                    6,
                    tzinfo=UTC,
                ),
                datetime(
                    2026,
                    8,
                    28,
                    10,
                    0,
                    tzinfo=UTC,
                ),
                0,
                7,
            ),
        ],
    )

    results = results_by_name(
        [
            check_first_event_is_order_created(
                connection
            ),
            check_shipment_requires_prior_payment(
                connection
            ),
            check_no_shipment_after_cancellation(
                connection
            ),
        ]
    )

    first_event_result = results[
        "lifecycle_first_event_is_order_created"
    ]

    shipment_payment_result = results[
        "lifecycle_shipment_requires_prior_payment"
    ]

    shipment_cancelled_result = results[
        "lifecycle_no_shipment_after_cancellation"
    ]

    assert first_event_result.status == "FAIL"
    assert first_event_result.observed == 1

    assert shipment_payment_result.status == "FAIL"
    assert shipment_payment_result.observed == 1

    assert shipment_cancelled_result.status == "FAIL"
    assert shipment_cancelled_result.observed == 1

    connection.close()