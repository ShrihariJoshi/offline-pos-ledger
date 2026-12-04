"""Ways the network and the terminal can change the order and number of deliveries."""
import random
from datetime import datetime, timedelta


def with_retries(events: list[dict], rng: random.Random, rate: float) -> list[dict]:
    """Resends some events later with the same event_id, as a terminal does after a lost ack."""
    stream = list(events)
    for event in events:
        if rng.random() < rate:
            stream.insert(rng.randint(stream.index(event) + 1, len(stream)), event)
    return stream


def shuffled_within(events: list[dict], rng: random.Random, window: int) -> list[dict]:
    """Reorders deliveries locally: each block of `window` events arrives in random order."""
    stream = []
    for start in range(0, len(events), window):
        block = events[start:start + window]
        rng.shuffle(block)
        stream.extend(block)
    return stream


def dependents_first(events: list[dict]) -> list[dict]:
    """Moves every return and void in front of the sale it references."""
    stream = list(events)
    for event in events:
        sale_id = event["payload"].get("sale_id")
        if event["event_type"] in ("return", "void"):
            stream.remove(event)
            sale_index = next(i for i, e in enumerate(stream) if e["event_id"] == sale_id)
            stream.insert(sale_index, event)
    return stream


def made_late(events: list[dict], rng: random.Random, rate: float, max_age: timedelta) -> list[dict]:
    """Back-dates some events by up to `max_age`, as if a terminal held them while offline."""
    stream = []
    for event in events:
        if rng.random() < rate:
            occurred_at = datetime.fromisoformat(event["occurred_at"]) - rng.random() * max_age
            event = {**event, "occurred_at": occurred_at.isoformat()}
        stream.append(event)
    return stream
