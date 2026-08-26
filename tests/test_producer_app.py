from src.producer.app import prepare_events_for_delivery
from src.producer.generator import generate_events


def test_dirty_mode_duplicates_one_logical_event():
    events = generate_events(
        event_count=5,
        seed=42,
    )

    delivery_events = prepare_events_for_delivery(
        events=events,
        duplicate_first_event=True,
    )

    assert len(events) == 5
    assert len(delivery_events) == 6

    assert (
        delivery_events[0].event_id
        == delivery_events[1].event_id
    )

    unique_event_ids = {
        event.event_id
        for event in delivery_events
    }

    assert len(unique_event_ids) == 5