CREATE OR REPLACE VIEW order_lifecycle AS

SELECT
    order_id,

    MIN(occurred_at)
        FILTER (
            WHERE event_type = 'order_created'
        ) AS created_at,

    MIN(occurred_at)
        FILTER (
            WHERE event_type = 'payment_completed'
        ) AS paid_at,

    MIN(occurred_at)
        FILTER (
            WHERE event_type = 'order_cancelled'
        ) AS cancelled_at,

    MIN(occurred_at)
        FILTER (
            WHERE event_type = 'order_shipped'
        ) AS shipped_at,

    COUNT(*)
        FILTER (
            WHERE event_type = 'order_created'
        ) AS created_event_count,

    COUNT(*)
        FILTER (
            WHERE event_type = 'payment_completed'
        ) AS payment_event_count,

    COUNT(*)
        FILTER (
            WHERE event_type = 'order_cancelled'
        ) AS cancelled_event_count,

    COUNT(*)
        FILTER (
            WHERE event_type = 'order_shipped'
        ) AS shipped_event_count

FROM curated_order_events

GROUP BY order_id;
