import duckdb


DEFAULT_BRONZE_GLOB = (
    "data/bronze/order_events/"
    "event_date=*/*.parquet"
)


def _escape_sql_string(value: str) -> str:
    return value.replace("'", "''")


def create_deduplicated_views(
    connection: duckdb.DuckDBPyConnection,
    *,
    bronze_glob: str = DEFAULT_BRONZE_GLOB,
) -> None:
    escaped_bronze_glob = _escape_sql_string(
        bronze_glob
    )

    connection.execute(
        f"""
        CREATE OR REPLACE VIEW bronze_order_events AS
        SELECT *
        FROM read_parquet(
            '{escaped_bronze_glob}',
            union_by_name = true
        )
        """
    )

    connection.execute(
        """
        CREATE OR REPLACE VIEW curated_order_events AS

        WITH ranked_events AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY event_id
                    ORDER BY
                        ingested_at,
                        kafka_partition,
                        kafka_offset
                ) AS occurrence_rank

            FROM bronze_order_events
        )

        SELECT * EXCLUDE (occurrence_rank)
        FROM ranked_events
        WHERE occurrence_rank = 1
        """
    )


def get_duplicate_metrics(
    connection: duckdb.DuckDBPyConnection,
) -> dict[str, int]:
    row = connection.execute(
        """
        SELECT
            COUNT(*) AS raw_count,
            COUNT(DISTINCT event_id)
                AS unique_event_count,
            COUNT(*) - COUNT(DISTINCT event_id)
                AS duplicate_count
        FROM bronze_order_events
        """
    ).fetchone()

    raw_count = row[0]
    unique_event_count = row[1]
    duplicate_count = row[2]

    return {
        "raw_count": raw_count,
        "unique_event_count": unique_event_count,
        "duplicate_count": duplicate_count,
    }