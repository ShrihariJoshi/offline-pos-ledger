import hashlib
import json
from typing import Any

from event_contract.envelope import EventEnvelope


def canonical_json(value: Any) -> str:
    # Sorted keys at every level, no whitespace, UTF-8 kept as is. Floats never reach here:
    # the envelope rejects them, so every number has exactly one text form.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def fingerprint(event: EventEnvelope) -> str:
    """SHA-256 over every envelope field and the payload, with occurred_at in canonical UTC form."""
    return hashlib.sha256(canonical_json(event.model_dump(mode="json")).encode()).hexdigest()


def batch_fingerprint(store_id: str, event_fingerprints: list[str]) -> str:
    """Identifies a batch by its store and the fingerprints of its events, in batch order."""
    return hashlib.sha256(canonical_json({"store_id": store_id, "events": event_fingerprints}).encode()).hexdigest()
