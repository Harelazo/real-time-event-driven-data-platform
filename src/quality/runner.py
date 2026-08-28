from dataclasses import dataclass
from typing import Literal

import duckdb


QualityStatus = Literal[
    "PASS",
    "WARN",
    "FAIL",
]


@dataclass(frozen=True)
class QualityCheckResult:
    check_name: str
    status: QualityStatus
    observed: int | float
    expected: str
    details: str


def check_bronze_required_fields(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    row = connection.execute(
        """
        SELECT
            COUNT(*) FILTER (
                WHERE
                    event_id IS NULL
                    OR order_id IS NULL
                    OR event_type IS NULL
                    OR schema_version IS NULL
                    OR occurred_at IS NULL
                    OR kafka_topic IS NULL
                    OR kafka_partition IS NULL
                    OR kafka_offset IS NULL
                    OR ingested_at IS NULL
                    OR event_date IS NULL
            ) AS bad_row_count,

            COUNT(*) FILTER (
                WHERE event_id IS NULL
            ) AS missing_event_id,

            COUNT(*) FILTER (
                WHERE order_id IS NULL
            ) AS missing_order_id,

            COUNT(*) FILTER (
                WHERE event_type IS NULL
            ) AS missing_event_type,

            COUNT(*) FILTER (
                WHERE schema_version IS NULL
            ) AS missing_schema_version,

            COUNT(*) FILTER (
                WHERE occurred_at IS NULL
            ) AS missing_occurred_at,

            COUNT(*) FILTER (
                WHERE kafka_topic IS NULL
            ) AS missing_kafka_topic,

            COUNT(*) FILTER (
                WHERE kafka_partition IS NULL
            ) AS missing_kafka_partition,

            COUNT(*) FILTER (
                WHERE kafka_offset IS NULL
            ) AS missing_kafka_offset,

            COUNT(*) FILTER (
                WHERE ingested_at IS NULL
            ) AS missing_ingested_at,

            COUNT(*) FILTER (
                WHERE event_date IS NULL
            ) AS missing_event_date

        FROM bronze_order_events
        """
    ).fetchone()

    bad_row_count = row[0]

    if bad_row_count == 0:
        return QualityCheckResult(
            check_name="bronze_required_fields",
            status="PASS",
            observed=0,
            expected=(
                "Required identity and Kafka metadata "
                "fields must not be NULL."
            ),
            details=(
                "All required Bronze fields are present."
            ),
        )

    field_names = [
        "event_id",
        "order_id",
        "event_type",
        "schema_version",
        "occurred_at",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "ingested_at",
        "event_date",
    ]

    missing_counts = {
        field_name: count
        for field_name, count in zip(
            field_names,
            row[1:],
        )
        if count > 0
    }

    return QualityCheckResult(
        check_name="bronze_required_fields",
        status="FAIL",
        observed=bad_row_count,
        expected=(
            "Required identity and Kafka metadata "
            "fields must not be NULL."
        ),
        details=(
            "Rows with missing required fields found. "
            f"Missing counts: {missing_counts}"
        ),
    )


def check_bronze_supported_schema_versions(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    unsupported_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM bronze_order_events
        WHERE
            event_type IS NOT NULL
            AND schema_version IS NOT NULL
            AND NOT (
                (
                    event_type = 'order_created'
                    AND schema_version IN (1, 2)
                )
                OR (
                    event_type IN (
                        'payment_completed',
                        'order_cancelled',
                        'order_shipped'
                    )
                    AND schema_version = 1
                )
            )
        """
    ).fetchone()[0]

    if unsupported_count == 0:
        return QualityCheckResult(
            check_name=(
                "bronze_supported_schema_versions"
            ),
            status="PASS",
            observed=0,
            expected=(
                "Persisted event_type/schema_version "
                "pairs must be supported."
            ),
            details=(
                "All persisted schema versions are "
                "supported."
            ),
        )

    return QualityCheckResult(
        check_name="bronze_supported_schema_versions",
        status="FAIL",
        observed=unsupported_count,
        expected=(
            "order_created supports v1/v2; "
            "payment_completed, order_cancelled and "
            "order_shipped support v1."
        ),
        details=(
            f"Found {unsupported_count} persisted "
            "events with unsupported event type / "
            "schema version combinations."
        ),
    )


def check_bronze_event_date_consistency(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    mismatch_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM bronze_order_events
        WHERE
            event_date IS NOT NULL
            AND occurred_at IS NOT NULL
            AND event_date
                <> CAST(occurred_at AS DATE)
        """
    ).fetchone()[0]

    if mismatch_count == 0:
        return QualityCheckResult(
            check_name=(
                "bronze_event_date_consistency"
            ),
            status="PASS",
            observed=0,
            expected=(
                "event_date must equal the date part "
                "of occurred_at."
            ),
            details=(
                "All event_date values match "
                "occurred_at."
            ),
        )

    return QualityCheckResult(
        check_name="bronze_event_date_consistency",
        status="FAIL",
        observed=mismatch_count,
        expected=(
            "event_date must equal the date part "
            "of occurred_at."
        ),
        details=(
            f"Found {mismatch_count} rows where "
            "event_date does not match occurred_at."
        ),
    )


def check_bronze_order_created_values(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    invalid_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM bronze_order_events
        WHERE
            event_type = 'order_created'
            AND (
                amount IS NULL
                OR amount <= 0
                OR item_count IS NULL
                OR item_count <= 0
            )
        """
    ).fetchone()[0]

    if invalid_count == 0:
        return QualityCheckResult(
            check_name=(
                "bronze_order_created_positive_values"
            ),
            status="PASS",
            observed=0,
            expected=(
                "Stored order_created events must "
                "retain positive amount and item_count."
            ),
            details=(
                "All stored order_created business "
                "values are valid."
            ),
        )

    return QualityCheckResult(
        check_name=(
            "bronze_order_created_positive_values"
        ),
        status="FAIL",
        observed=invalid_count,
        expected=(
            "Stored order_created events must retain "
            "amount > 0 and item_count > 0."
        ),
        details=(
            f"Found {invalid_count} order_created "
            "rows with invalid stored business values."
        ),
    )


def check_bronze_duplicates(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    row = connection.execute(
        """
        SELECT
            COUNT(*) AS raw_count,
            COUNT(DISTINCT event_id)
                AS unique_event_count
        FROM bronze_order_events
        """
    ).fetchone()

    raw_count = row[0]
    unique_event_count = row[1]

    duplicate_count = (
        raw_count - unique_event_count
    )

    if duplicate_count == 0:
        return QualityCheckResult(
            check_name="bronze_duplicate_events",
            status="PASS",
            observed=0,
            expected=(
                "Duplicates are allowed in Bronze, "
                "but their count must be measured."
            ),
            details="No duplicate event_id values found.",
        )

    return QualityCheckResult(
        check_name="bronze_duplicate_events",
        status="WARN",
        observed=duplicate_count,
        expected=(
            "Duplicates are allowed in Bronze, "
            "but their count must be measured."
        ),
        details=(
            f"Found {duplicate_count} duplicate "
            "Bronze event occurrences. "
            "This can be valid under at-least-once "
            "ingestion."
        ),
    )


def check_curated_event_id_uniqueness(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    duplicate_event_id_count = (
        connection.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT event_id
                FROM curated_order_events
                GROUP BY event_id
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
    )

    if duplicate_event_id_count == 0:
        return QualityCheckResult(
            check_name="curated_event_id_uniqueness",
            status="PASS",
            observed=0,
            expected=(
                "Every event_id must appear at most "
                "once in Curated."
            ),
            details=(
                "Curated contains one logical row "
                "per event_id."
            ),
        )

    return QualityCheckResult(
        check_name="curated_event_id_uniqueness",
        status="FAIL",
        observed=duplicate_event_id_count,
        expected=(
            "Every event_id must appear at most "
            "once in Curated."
        ),
        details=(
            f"Found {duplicate_event_id_count} "
            "event_id values that appear more than "
            "once in Curated."
        ),
    )

def check_first_event_is_order_created(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    anomaly_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM order_anomalies
        WHERE anomaly_type =
            'first_event_is_not_order_created'
        """
    ).fetchone()[0]

    if anomaly_count == 0:
        return QualityCheckResult(
            check_name=(
                "lifecycle_first_event_is_order_created"
            ),
            status="PASS",
            observed=0,
            expected=(
                "Every order must begin with "
                "order_created."
            ),
            details=(
                "All orders begin with order_created."
            ),
        )

    return QualityCheckResult(
        check_name=(
            "lifecycle_first_event_is_order_created"
        ),
        status="FAIL",
        observed=anomaly_count,
        expected=(
            "Every order must begin with order_created."
        ),
        details=(
            f"Found {anomaly_count} orders whose "
            "first event is not order_created."
        ),
    )


def check_shipment_requires_prior_payment(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    anomaly_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM order_anomalies
        WHERE anomaly_type =
            'shipment_without_prior_payment'
        """
    ).fetchone()[0]

    if anomaly_count == 0:
        return QualityCheckResult(
            check_name=(
                "lifecycle_shipment_requires_prior_payment"
            ),
            status="PASS",
            observed=0,
            expected=(
                "Every shipment must have a prior "
                "payment_completed event."
            ),
            details=(
                "All shipments have a prior payment."
            ),
        )

    return QualityCheckResult(
        check_name=(
            "lifecycle_shipment_requires_prior_payment"
        ),
        status="FAIL",
        observed=anomaly_count,
        expected=(
            "Every shipment must have a prior "
            "payment_completed event."
        ),
        details=(
            f"Found {anomaly_count} shipments without "
            "a prior payment_completed event."
        ),
    )


def check_no_shipment_after_cancellation(
    connection: duckdb.DuckDBPyConnection,
) -> QualityCheckResult:
    anomaly_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM order_anomalies
        WHERE anomaly_type =
            'shipment_after_cancellation'
        """
    ).fetchone()[0]

    if anomaly_count == 0:
        return QualityCheckResult(
            check_name=(
                "lifecycle_no_shipment_after_cancellation"
            ),
            status="PASS",
            observed=0,
            expected=(
                "An order must not be shipped after "
                "it has been cancelled."
            ),
            details=(
                "No shipments occurred after cancellation."
            ),
        )

    return QualityCheckResult(
        check_name=(
            "lifecycle_no_shipment_after_cancellation"
        ),
        status="FAIL",
        observed=anomaly_count,
        expected=(
            "An order must not be shipped after "
            "it has been cancelled."
        ),
        details=(
            f"Found {anomaly_count} shipments that "
            "occurred after cancellation."
        ),
    )
def run_quality_checks(
    connection: duckdb.DuckDBPyConnection,
) -> list[QualityCheckResult]:
    return [
        check_bronze_required_fields(connection),
        check_bronze_supported_schema_versions(
            connection
        ),
        check_bronze_event_date_consistency(
            connection
        ),
        check_bronze_order_created_values(
            connection
        ),
        check_bronze_duplicates(connection),
        check_curated_event_id_uniqueness(
            connection
        ),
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