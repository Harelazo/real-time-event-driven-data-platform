CREATE OR REPLACE VIEW order_event_sequence AS

SELECT
    event_id,
    order_id,
    event_type,
    occurred_at,
    ingested_at,
    kafka_partition,
    kafka_offset,

    ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY
            occurred_at,
            ingested_at,
            kafka_partition,
            kafka_offset
    ) AS event_position

FROM curated_order_events;