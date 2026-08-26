# python -m pytest -v tests/test_producer_generator.py

import pytest

from src.producer.generator import generate_events


def test_same_seed_produces_same_events():
    events_a = generate_events(event_count=20, seed=42)
    events_b = generate_events(event_count=20, seed=42)

    assert events_a == events_b


def test_generator_returns_requested_event_count():
    events = generate_events(event_count=20, seed=42)

    assert len(events) == 20


def test_different_seed_changes_event_sequence():
    events_a = generate_events(event_count=20, seed=42)
    events_b = generate_events(event_count=20, seed=99)

    assert events_a != events_b


def test_different_seeds_do_not_reuse_event_ids():
    events_a = generate_events(event_count=20, seed=42)
    events_b = generate_events(event_count=20, seed=99)

    event_ids_a = {event.event_id for event in events_a}
    event_ids_b = {event.event_id for event in events_b}

    assert event_ids_a.isdisjoint(event_ids_b)


def test_generated_order_lifecycles_are_coherent():
    events = generate_events(event_count=100, seed=42)

    events_by_order = {}

    for event in events:
        events_by_order.setdefault(
            event.order_id,
            [],
        ).append(event.event_type)

    for lifecycle in events_by_order.values():
        assert lifecycle[0] == "order_created"

        if len(lifecycle) == 1:
            continue

        assert lifecycle[1] in {
            "payment_completed",
            "order_cancelled",
        }

        if lifecycle[1] == "order_cancelled":
            assert len(lifecycle) == 2

        if len(lifecycle) == 3:
            assert lifecycle == [
                "order_created",
                "payment_completed",
                "order_shipped",
            ]


def test_negative_event_count_is_rejected():
    with pytest.raises(ValueError):
        generate_events(
            event_count=-1,
            seed=42,
        )


def test_different_seeds_do_not_reuse_order_ids():
    events_a = generate_events(event_count=20, seed=42)
    events_b = generate_events(event_count=20, seed=99)

    order_ids_a = {event.order_id for event in events_a}
    order_ids_b = {event.order_id for event in events_b}

    assert order_ids_a.isdisjoint(order_ids_b)


def test_generator_can_generate_v2_order_created_events():
    events = generate_events(
        event_count=20,
        seed=42,
        order_created_version=2,
    )

    created_events = [
        event
        for event in events
        if event.event_type == "order_created"
    ]

    assert created_events

    for event in created_events:
        assert event.schema_version == 2
        assert event.payload.sales_channel in {
            "web",
            "mobile_app",
            "partner",
        }


def test_unsupported_order_created_version_is_rejected():
    with pytest.raises(ValueError):
        generate_events(
            event_count=20,
            seed=42,
            order_created_version=3,
        )