from decimal import Decimal


import pytest

from pydantic import ValidationError

from src.contracts.events import (
    OrderCreatedEvent,
    OrderCreatedEventV2,
    PaymentCompletedEvent,
    OrderCancelledEvent,
    OrderShippedEvent,
    event_adapter,
)
def test_valid_order_created_event():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "event_type": "order_created",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {
        "customer_id": "customer-42",
        "amount": "219.90",
        "currency": "USD",
        "item_count": 3
      }
    }
    """

    event = event_adapter.validate_json(raw_json)

    assert isinstance(event, OrderCreatedEvent)
    assert event.order_id == "order-123"
    assert event.payload.amount == Decimal("219.90")

def test_order_created_json_round_trip():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "event_type": "order_created",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {
        "customer_id": "customer-42",
        "amount": "219.90",
        "currency": "USD",
        "item_count": 3
      }
    }
    """

    event = event_adapter.validate_json(raw_json)

    serialized_json = event.model_dump_json()

    reparsed_event = event_adapter.validate_json(serialized_json)

    assert reparsed_event == event

def test_missing_required_field_is_rejected():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "event_type": "order_created",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {
        "amount": "219.90",
        "currency": "USD",
        "item_count": 3
      }
    }
    """

    with pytest.raises(ValidationError) as exc_info:
        event_adapter.validate_json(raw_json)

    assert exc_info.value.errors()[0]["type"] == "missing"


def test_wrong_type_is_rejected():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "event_type": "order_created",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {
        "customer_id": "customer-42",
        "amount": "219.90",
        "currency": "USD",
        "item_count": "3"
      }
    }
    """

    with pytest.raises(ValidationError):
        event_adapter.validate_json(raw_json)


def test_invalid_amount_is_rejected():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "event_type": "order_created",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {
        "customer_id": "customer-42",
        "amount": "-1.00",
        "currency": "USD",
        "item_count": 3
      }
    }
    """

    with pytest.raises(ValidationError):
        event_adapter.validate_json(raw_json)


def test_unsupported_event_type_is_rejected():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "event_type": "order_refunded",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {}
    }
    """

    with pytest.raises(ValidationError) as exc_info:
        event_adapter.validate_json(raw_json)

    assert exc_info.value.errors()[0]["type"] == "union_tag_invalid"


def test_unsupported_schema_version_is_rejected():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "event_type": "order_created",
      "schema_version": 3,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {
        "customer_id": "customer-42",
        "amount": "219.90",
        "currency": "USD",
        "item_count": 3
      }
    }
    """

    with pytest.raises(ValidationError) as exc_info:
        event_adapter.validate_json(raw_json)

    assert exc_info.value.errors()[0]["type"] == "union_tag_invalid"


def test_valid_payment_completed_event():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440001",
      "event_type": "payment_completed",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:31:00Z",
      "order_id": "order-123",
      "payload": {
        "payment_method": "credit_card",
        "transaction_id": "txn-456"
      }
    }
    """

    event = event_adapter.validate_json(raw_json)

    assert isinstance(event, PaymentCompletedEvent)
    assert event.payload.transaction_id == "txn-456"


def test_valid_order_cancelled_event():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440002",
      "event_type": "order_cancelled",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:32:00Z",
      "order_id": "order-123",
      "payload": {
        "reason": "customer_request"
      }
    }
    """

    event = event_adapter.validate_json(raw_json)

    assert isinstance(event, OrderCancelledEvent)
    assert event.payload.reason == "customer_request"


def test_valid_order_shipped_event():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440003",
      "event_type": "order_shipped",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:33:00Z",
      "order_id": "order-123",
      "payload": {
        "carrier": "DHL",
        "tracking_id": "track-789"
      }
    }
    """

    event = event_adapter.validate_json(raw_json)

    assert isinstance(event, OrderShippedEvent)
    assert event.payload.tracking_id == "track-789"
def test_extra_payload_field_is_rejected():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "event_type": "order_created",
      "schema_version": 1,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {
        "customer_id": "customer-42",
        "amount": "219.90",
        "currency": "USD",
        "item_count": 3,
        "unexpected_field": "should fail"
      }
    }
    """

    with pytest.raises(ValidationError) as exc_info:
        event_adapter.validate_json(raw_json)

    assert exc_info.value.errors()[0]["type"] == "extra_forbidden"


def test_valid_order_created_v2_event():
    raw_json = """
    {
      "event_id": "550e8400-e29b-41d4-a716-446655440010",
      "event_type": "order_created",
      "schema_version": 2,
      "occurred_at": "2026-08-21T17:30:00Z",
      "order_id": "order-123",
      "payload": {
        "customer_id": "customer-42",
        "amount": "219.90",
        "currency": "USD",
        "item_count": 3,
        "sales_channel": "web"
      }
    }
    """

    event = event_adapter.validate_json(raw_json)

    assert isinstance(event, OrderCreatedEventV2)
    assert event.schema_version == 2
    assert event.payload.sales_channel == "web"