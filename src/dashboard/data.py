from datetime import date
from pathlib import Path

import duckdb

from backfill.rebuild import (
    DEFAULT_BRONZE_ROOT,
    DEFAULT_SQL_DIR,
    rebuild_downstream_views,
)
from curated.dedup import get_duplicate_metrics
from quality.app import build_quality_report
from quality.runner import run_quality_checks


def _fetch_one_dict(
    connection: duckdb.DuckDBPyConnection,
    query: str,
) -> dict[str, object]:
    cursor = connection.execute(query)
    row = cursor.fetchone()

    if row is None:
        return {}

    column_names = [
        column[0]
        for column in cursor.description
    ]

    return dict(zip(column_names, row))


def _fetch_all_dicts(
    connection: duckdb.DuckDBPyConnection,
    query: str,
) -> list[dict[str, object]]:
    cursor = connection.execute(query)
    rows = cursor.fetchall()

    column_names = [
        column[0]
        for column in cursor.description
    ]

    return [
        dict(zip(column_names, row))
        for row in rows
    ]


def load_order_metrics(
    connection: duckdb.DuckDBPyConnection,
) -> dict[str, object]:
    return _fetch_one_dict(
        connection,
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
        """,
    )


def load_anomalies(
    connection: duckdb.DuckDBPyConnection,
) -> list[dict[str, object]]:
    return _fetch_all_dicts(
        connection,
        """
        SELECT
            order_id,
            event_id,
            event_type,
            occurred_at,
            event_position,
            anomaly_type
        FROM order_anomalies
        ORDER BY occurred_at, order_id, event_id
        """,
    )


def load_schema_versions(
    connection: duckdb.DuckDBPyConnection,
) -> list[dict[str, object]]:
    return _fetch_all_dicts(
        connection,
        """
        SELECT
            event_type,
            schema_version,
            COUNT(*) AS event_count
        FROM bronze_order_events
        GROUP BY
            event_type,
            schema_version
        ORDER BY
            event_type,
            schema_version
        """,
    )


def load_dashboard_data(
    *,
    bronze_root: Path = DEFAULT_BRONZE_ROOT,
    sql_dir: Path = DEFAULT_SQL_DIR,
    event_date: date | None = None,
) -> dict[str, object]:
    connection = duckdb.connect()

    try:
        rebuild_downstream_views(
            connection,
            bronze_root=bronze_root,
            sql_dir=sql_dir,
            event_date=event_date,
        )

        quality_results = run_quality_checks(
            connection
        )

        return {
            "metrics": load_order_metrics(
                connection
            ),
            "duplicates": get_duplicate_metrics(
                connection
            ),
            "anomalies": load_anomalies(
                connection
            ),
            "schema_versions": load_schema_versions(
                connection
            ),
            "quality": build_quality_report(
                quality_results
            ),
        }
    finally:
        connection.close()