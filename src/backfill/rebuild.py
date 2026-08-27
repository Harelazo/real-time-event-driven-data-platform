from datetime import date
from pathlib import Path

import duckdb

from curated.dedup import create_deduplicated_views


DEFAULT_BRONZE_ROOT = Path(
    "data/bronze/order_events"
)

DEFAULT_SQL_DIR = Path("sql")

ANALYTICS_SQL_FILES = (
    "order_lifecycle.sql",
    "order_metrics.sql",
    "order_event_sequence.sql",
    "order_anomalies.sql",
)


def build_bronze_glob(
    *,
    bronze_root: Path = DEFAULT_BRONZE_ROOT,
    event_date: date | None = None,
) -> str:
    if event_date is None:
        parquet_pattern = (
            bronze_root
            / "event_date=*"
            / "*.parquet"
        )
    else:
        parquet_pattern = (
            bronze_root
            / f"event_date={event_date.isoformat()}"
            / "*.parquet"
        )

    return str(parquet_pattern)


def rebuild_downstream_views(
    connection: duckdb.DuckDBPyConnection,
    *,
    bronze_root: Path = DEFAULT_BRONZE_ROOT,
    sql_dir: Path = DEFAULT_SQL_DIR,
    event_date: date | None = None,
) -> None:
    bronze_glob = build_bronze_glob(
        bronze_root=bronze_root,
        event_date=event_date,
    )

    create_deduplicated_views(
        connection,
        bronze_glob=bronze_glob,
    )

    for sql_file_name in ANALYTICS_SQL_FILES:
        sql_path = sql_dir / sql_file_name
        sql = sql_path.read_text()

        connection.execute(sql)