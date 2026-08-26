from datetime import datetime
from uuid import UUID
from typing import Annotated, Literal
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter


class OrderCreatedPayload(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
    )

    customer_id: str = Field(min_length=1)
    amount: Decimal = Field(gt=0)
    currency: str = Field(min_length=1)
    item_count: int = Field(gt=0)


class OrderCreatedPayloadV2(OrderCreatedPayload):
    sales_channel: str | None = Field(default=None, min_length=1)


class PaymentCompletedPayload(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
    )

    payment_method: str = Field(min_length=1)
    transaction_id: str = Field(min_length=1)


class OrderCancelledPayload(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
    )

    reason: str = Field(min_length=1)


class OrderShippedPayload(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
    )

    carrier: str = Field(min_length=1)
    tracking_id: str = Field(min_length=1)


class EventEnvelopeBase(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
    )

    event_id: UUID
    event_type: Literal[
        "order_created",
        "payment_completed",
        "order_cancelled",
        "order_shipped",
    ]
    occurred_at: datetime
    order_id: str = Field(min_length=1)


class EventEnvelope(EventEnvelopeBase):
    schema_version: Literal[1]


class EventEnvelopeV2(EventEnvelopeBase):
    schema_version: Literal[2]


class OrderCreatedEvent(EventEnvelope):
    event_type: Literal["order_created"]
    payload: OrderCreatedPayload


class OrderCreatedEventV2(EventEnvelopeV2):
    event_type: Literal["order_created"]
    payload: OrderCreatedPayloadV2


class PaymentCompletedEvent(EventEnvelope):
    event_type: Literal["payment_completed"]
    payload: PaymentCompletedPayload


class OrderCancelledEvent(EventEnvelope):
    event_type: Literal["order_cancelled"]
    payload: OrderCancelledPayload


class OrderShippedEvent(EventEnvelope):
    event_type: Literal["order_shipped"]
    payload: OrderShippedPayload


V1_EVENT = Annotated[
    OrderCreatedEvent
    | PaymentCompletedEvent
    | OrderCancelledEvent
    | OrderShippedEvent,
    Field(discriminator="event_type"),
]

V2_EVENT = Annotated[
    OrderCreatedEventV2,
    Field(discriminator="event_type"),
]

EVENT = Annotated[
    V1_EVENT | V2_EVENT,
    Field(discriminator="schema_version"),
]

event_adapter = TypeAdapter(EVENT)