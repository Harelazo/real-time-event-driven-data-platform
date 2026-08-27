import argparse
import json
from datetime import date
from pathlib import Path

import duckdb

from backfill.rebuild import rebuild_downstream_views


def parse_event_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "event date must use YYYY-MM-DD format"
        ) from exc


def build_report(
    connection: duckdb.DuckDBPyConnection,
    *,
    event_date: date | None,
) -> dict:
    curated_event_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM curated_order_events
        """
    ).fetchone()[0]

    anomaly_count = connection.execute(
        """
        SELECT COUNT(*)
        FROM order_anomalies
        """
    ).fetchone()[0]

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

    return {
        "mode": (
            "bounded"
            if event_date is not None
            else "full"
        ),
        "event_date": (
            event_date.isoformat()
            if event_date is not None
            else None
        ),
        "curated_event_count": curated_event_count,
        "total_orders": metrics[0],
        "paid_orders": metrics[1],
        "cancelled_orders": metrics[2],
        "shipped_orders": metrics[3],
        "payment_completion_rate": metrics[4],
        "cancellation_rate": metrics[5],
        "avg_creation_to_payment_seconds": metrics[6],
        "avg_creation_to_shipment_seconds": metrics[7],
        "anomaly_count": anomaly_count,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Rebuild downstream analytical state "
            "from existing Bronze Parquet."
        )
    )

    parser.add_argument(
        "--bronze-root",
        type=Path,
        default=Path(
            "data/bronze/order_events"
        ),
        help=(
            "Path to the Bronze order-events directory."
        ),
    )

    parser.add_argument(
        "--event-date",
        type=parse_event_date,
        default=None,
        help=(
            "Optional bounded backfill date "
            "in YYYY-MM-DD format."
        ),
    )

    args = parser.parse_args()

    connection = duckdb.connect()

    try:
        rebuild_downstream_views(
            connection,
            bronze_root=args.bronze_root,
            event_date=args.event_date,
        )

        report = build_report(
            connection,
            event_date=args.event_date,
        )

        print(
            json.dumps(
                report,
                indent=2,
                sort_keys=True,
            )
        )
    finally:
        connection.close()


if __name__ == "__main__":
    main()