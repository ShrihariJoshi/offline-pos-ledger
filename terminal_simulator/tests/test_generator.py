import random
from datetime import datetime, timedelta, timezone

from terminal_simulator.event_generator import EventGenerator
from terminal_simulator.scenarios import dependents_first, made_late, with_retries

START = datetime(2026, 12, 4, 9, 0, tzinfo=timezone.utc)


def generate(terminal_id: str = "POS-001", seed: int = 7, count: int = 300) -> list[dict]:
    return EventGenerator("STORE-001", terminal_id, seed, START, timedelta(seconds=30)).generate(count)


def test_same_seed_gives_the_same_stream():
    assert generate() == generate()
    assert generate()[0]["event_id"] != generate("POS-002")[0]["event_id"]


def test_terminal_has_its_own_gapless_sequence():
    assert [e["terminal_sequence"] for e in generate()] == list(range(1, 301))


def test_all_event_types_appear_with_integer_money():
    events = generate()
    assert {e["event_type"] for e in events} == {
        "sale", "return", "void", "giftcard_redeem", "loyalty_earn", "loyalty_burn"}
    for event in events:
        for key in ("total_minor", "amount_minor", "points"):
            assert isinstance(event["payload"].get(key, 0), int)


def test_returns_and_voids_reference_an_earlier_sale():
    seen_sales = set()
    for event in generate():
        if event["event_type"] in ("return", "void"):
            assert event["payload"]["sale_id"] in seen_sales
        if event["event_type"] == "sale":
            seen_sales.add(event["event_id"])


def test_dependents_first_delivers_returns_and_voids_before_their_sale():
    stream = dependents_first(generate())
    position = {e["event_id"]: i for i, e in enumerate(stream)}
    for event in stream:
        if event["event_type"] in ("return", "void"):
            assert position[event["event_id"]] < position[event["payload"]["sale_id"]]


def test_retries_resend_identical_events():
    events = generate()
    stream = with_retries(events, random.Random(1), rate=0.2)
    assert len(stream) > len(events)
    by_id = {e["event_id"]: e for e in events}
    assert all(e == by_id[e["event_id"]] for e in stream)


def test_late_events_are_at_most_48_hours_old():
    events = generate()
    late = made_late(events, random.Random(1), rate=0.5, max_age=timedelta(hours=48))
    shifts = [datetime.fromisoformat(a["occurred_at"]) - datetime.fromisoformat(b["occurred_at"])
              for a, b in zip(events, late)]
    assert any(shifts)
    assert all(timedelta(0) <= shift <= timedelta(hours=48) for shift in shifts)
