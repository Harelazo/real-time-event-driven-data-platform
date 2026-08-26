from datetime import UTC, datetime, timedelta
from decimal import Decimal
from random import Random
from uuid import NAMESPACE_URL, uuid5

from contracts.events import (
    OrderCreatedEvent,
    OrderCreatedEventV2,
    OrderCreatedPayload,
    OrderCreatedPayloadV2,
    PaymentCompletedEvent,
    PaymentCompletedPayload,
    OrderCancelledEvent,
    OrderCancelledPayload,
    OrderShippedEvent,
    OrderShippedPayload,
)


def _build_order_id(
    seed: int,
    order_number: int,
) -> str:
    return f"order-{seed}-{order_number:06d}"


def _build_event_id(
    seed: int,
    event_number: int,
):
    return uuid5(
        NAMESPACE_URL,
        f"project4:{seed}:{event_number}",
    )


def generate_events(
    event_count: int,
    seed: int,
    order_created_version: int = 1,
):
    if event_count < 0:
        raise ValueError(
            "event_count must be non-negative"
        )

    if order_created_version not in {1, 2}:
        raise ValueError(
            "order_created_version must be 1 or 2"
        )

    rng = Random(seed)

    events = []
    base_time = datetime(
        2026,
        1,
        1,
        12,
        0,
        tzinfo=UTC,
    )
    order_number = 1

    while len(events) < event_count:
        order_id = _build_order_id(
            seed=seed,
            order_number=order_number,
        )

        customer_id = (
            f"customer-{order_number:06d}"
        )

        item_count = rng.randint(
            1,
            5,
        )

        amount_cents = rng.randint(
            2000,
            30000,
        )

        amount = (
            Decimal(amount_cents)
            / Decimal("100")
        )

        event_number = len(events) + 1

        occurred_at = (
            base_time
            + timedelta(
                seconds=event_number - 1
            )
        )

        if order_created_version == 1:
            created_event = OrderCreatedEvent(
                event_id=_build_event_id(
                    seed=seed,
                    event_number=event_number,
                ),
                event_type="order_created",
                schema_version=1,
                occurred_at=occurred_at,
                order_id=order_id,
                payload=OrderCreatedPayload(
                    customer_id=customer_id,
                    amount=amount,
                    currency="USD",
                    item_count=item_count,
                ),
            )

        else:
            sales_channel = rng.choice(
                [
                    "web",
                    "mobile_app",
                    "partner",
                ]
            )

            created_event = OrderCreatedEventV2(
                event_id=_build_event_id(
                    seed=seed,
                    event_number=event_number,
                ),
                event_type="order_created",
                schema_version=2,
                occurred_at=occurred_at,
                order_id=order_id,
                payload=OrderCreatedPayloadV2(
                    customer_id=customer_id,
                    amount=amount,
                    currency="USD",
                    item_count=item_count,
                    sales_channel=sales_channel,
                ),
            )

        events.append(
            created_event
        )

        if len(events) >= event_count:
            break

        event_number = len(events) + 1

        if rng.random() < 0.8:
            payment_method = rng.choice(
                [
                    "credit_card",
                    "paypal",
                    "bank_transfer",
                ]
            )

            payment_event = (
                PaymentCompletedEvent(
                    event_id=_build_event_id(
                        seed=seed,
                        event_number=event_number,
                    ),
                    event_type=(
                        "payment_completed"
                    ),
                    schema_version=1,
                    occurred_at=(
                        base_time
                        + timedelta(
                            seconds=(
                                event_number - 1
                            )
                        )
                    ),
                    order_id=order_id,
                    payload=(
                        PaymentCompletedPayload(
                            payment_method=(
                                payment_method
                            ),
                            transaction_id=(
                                f"txn-{order_number:06d}"
                            ),
                        )
                    ),
                )
            )

            events.append(
                payment_event
            )

            if len(events) < event_count:
                if rng.random() < 0.9:
                    event_number = (
                        len(events) + 1
                    )

                    carrier = rng.choice(
                        [
                            "UPS",
                            "FedEx",
                            "DHL",
                        ]
                    )

                    shipped_event = (
                        OrderShippedEvent(
                            event_id=(
                                _build_event_id(
                                    seed=seed,
                                    event_number=(
                                        event_number
                                    ),
                                )
                            ),
                            event_type=(
                                "order_shipped"
                            ),
                            schema_version=1,
                            occurred_at=(
                                base_time
                                + timedelta(
                                    seconds=(
                                        event_number
                                        - 1
                                    )
                                )
                            ),
                            order_id=order_id,
                            payload=(
                                OrderShippedPayload(
                                    carrier=carrier,
                                    tracking_id=(
                                        f"trk-{order_number:06d}"
                                    ),
                                )
                            ),
                        )
                    )

                    events.append(
                        shipped_event
                    )

        else:
            reason = rng.choice(
                [
                    "customer_request",
                    "payment_issue",
                    "out_of_stock",
                ]
            )

            cancelled_event = (
                OrderCancelledEvent(
                    event_id=_build_event_id(
                        seed=seed,
                        event_number=event_number,
                    ),
                    event_type=(
                        "order_cancelled"
                    ),
                    schema_version=1,
                    occurred_at=(
                        base_time
                        + timedelta(
                            seconds=(
                                event_number - 1
                            )
                        )
                    ),
                    order_id=order_id,
                    payload=OrderCancelledPayload(
                        reason=reason,
                    ),
                )
            )

            events.append(
                cancelled_event
            )

        order_number += 1

    return events