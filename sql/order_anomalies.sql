CREATE OR REPLACE VIEW order_anomalies AS

SELECT
    order_id,
    event_id,
    event_type,
    occurred_at,
    event_position,

    CASE
        WHEN
            event_position = 1
            AND event_type <> 'order_created'
        THEN 'first_event_is_not_order_created'

        WHEN
            event_type = 'order_shipped'
            AND NOT EXISTS (
                SELECT 1
                FROM order_event_sequence previous_event
                WHERE
                    previous_event.order_id =
                        current_event.order_id
                    AND previous_event.event_position
                        < current_event.event_position
                    AND previous_event.event_type =
                        'payment_completed'
            )
        THEN 'shipment_without_prior_payment'

        WHEN
            event_type = 'order_shipped'
            AND EXISTS (
                SELECT 1
                FROM order_event_sequence previous_event
                WHERE
                    previous_event.order_id =
                        current_event.order_id
                    AND previous_event.event_position
                        < current_event.event_position
                    AND previous_event.event_type =
                        'order_cancelled'
            )
        THEN 'shipment_after_cancellation'

        ELSE NULL
    END AS anomaly_type

FROM order_event_sequence current_event

WHERE anomaly_type IS NOT NULL;