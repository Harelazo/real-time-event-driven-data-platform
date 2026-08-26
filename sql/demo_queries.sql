-- Sprint 9 — DuckDB Analytics Demo


-- 1. Raw records vs unique logical events

SELECT
    COUNT(*) AS raw_count,
    COUNT(DISTINCT event_id) AS unique_event_count,
    COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_count
FROM bronze_order_events;


-- 2. Unique events by type

SELECT
    event_type,
    COUNT(*) AS event_count
FROM curated_order_events
GROUP BY event_type
ORDER BY event_type;


-- 3. Order lifecycle status counts

SELECT
    COUNT(*) AS total_orders,
    COUNT(*) FILTER (
        WHERE paid_at IS NOT NULL
    ) AS paid_orders,
    COUNT(*) FILTER (
        WHERE cancelled_at IS NOT NULL
    ) AS cancelled_orders,
    COUNT(*) FILTER (
        WHERE shipped_at IS NOT NULL
    ) AS shipped_orders
FROM order_lifecycle;


-- 4. Business rates

SELECT
    payment_completion_rate,
    cancellation_rate
FROM order_metrics;


-- 5. Lifecycle latency

SELECT
    avg_creation_to_payment_seconds,
    avg_creation_to_shipment_seconds
FROM order_metrics;


-- 6. Detected lifecycle anomalies

SELECT
    order_id,
    event_type,
    occurred_at,
    anomaly_type
FROM order_anomalies
ORDER BY order_id, event_position;


-- 7. Example partition-filtered analytics

SELECT
    event_date,
    COUNT(*) AS event_count
FROM curated_order_events
WHERE event_date = DATE '2026-01-01'
GROUP BY event_date;