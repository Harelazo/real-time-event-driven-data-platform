CREATE OR REPLACE VIEW order_metrics AS

SELECT
    COUNT(*) AS total_orders,

    COUNT(*)
        FILTER (
            WHERE paid_at IS NOT NULL
        ) AS paid_orders,

    COUNT(*)
        FILTER (
            WHERE cancelled_at IS NOT NULL
        ) AS cancelled_orders,

    COUNT(*)
        FILTER (
            WHERE shipped_at IS NOT NULL
        ) AS shipped_orders,

    COUNT(*)
        FILTER (
            WHERE paid_at IS NOT NULL
        )::DOUBLE
        / NULLIF(COUNT(*), 0)
        AS payment_completion_rate,

    COUNT(*)
        FILTER (
            WHERE cancelled_at IS NOT NULL
        )::DOUBLE
        / NULLIF(COUNT(*), 0)
        AS cancellation_rate,

    AVG(
        date_diff(
            'second',
            created_at,
            paid_at
        )
    )
        FILTER (
            WHERE
                created_at IS NOT NULL
                AND paid_at IS NOT NULL
        )
        AS avg_creation_to_payment_seconds,

    AVG(
        date_diff(
            'second',
            created_at,
            shipped_at
        )
    )
        FILTER (
            WHERE
                created_at IS NOT NULL
                AND shipped_at IS NOT NULL
        )
        AS avg_creation_to_shipment_seconds

FROM order_lifecycle;