from dataclasses import dataclass
from uuid import UUID

import httpx

from app.sync_repository import request_body

# What the worker should do with the batch after one upload attempt.
ACKNOWLEDGED = "acknowledged"  # central committed it: mark its events DELIVERED
RETRY = "retry"                # transient: send the same batch again later
PAUSE = "pause"                # our credentials are wrong: retry slowly until someone fixes them
BLOCK = "block"                # central refuses this exact batch: stop and investigate

RETRY_AFTER_DEFAULT_SECONDS = 5.0


@dataclass
class Expected:
    """What central's receipt must say about the batch we sent."""
    batch_id: UUID
    store_id: str
    fingerprint: str
    event_count: int


@dataclass
class UploadResult:
    action: str
    error: str | None = None  # "category: detail"; never payloads or tokens
    retry_after: float | None = None


class CentralClient:
    def __init__(self, http: httpx.Client, token: str):
        self.http = http
        self.headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    def upload(self, batch_id: UUID, store_id: str, fingerprint: str, events: list[dict]) -> UploadResult:
        body = request_body(batch_id, store_id, events)
        try:
            response = self.http.post("/api/v1/events/batch", content=body, headers=self.headers)
        except httpx.TimeoutException as exc:
            return UploadResult(RETRY, f"timeout: {type(exc).__name__}")
        except httpx.TransportError as exc:
            return UploadResult(RETRY, f"network: {type(exc).__name__}")
        return classify(response, Expected(batch_id, store_id, fingerprint, len(events)))


def classify(response: httpx.Response, expected: Expected) -> UploadResult:
    status = response.status_code
    if status in (200, 201):
        problem = receipt_problem(response.json(), expected)
        return UploadResult(BLOCK, f"invalid_acknowledgement: {problem}") if problem else UploadResult(ACKNOWLEDGED)
    if status == 429:
        return UploadResult(RETRY, "rate_limited: 429", retry_after=retry_after(response))
    if status >= 500:
        return UploadResult(RETRY, f"server_error: {status}")
    if status in (401, 403):
        return UploadResult(PAUSE, f"auth: {status}")
    if status == 409:
        return UploadResult(BLOCK, f"conflict: {response.json().get('detail')}")
    if status == 413:
        # Central rejects it before committing, but we do not split automatically: see docs/SYNC.md.
        return UploadResult(BLOCK, "too_large: 413")
    if status == 422:
        errors = response.json().get("detail", [])
        return UploadResult(BLOCK, "invalid_batch: " + "; ".join(f"{e.get('loc')}: {e.get('msg')}" for e in errors))
    return UploadResult(BLOCK, f"unexpected_status: {status}")


def receipt_problem(receipt: dict, expected: Expected) -> str | None:
    """A 2xx only counts if the receipt describes exactly the batch we sent."""
    for field, value in (("batch_id", str(expected.batch_id)), ("store_id", expected.store_id),
                         ("status", "COMMITTED"), ("event_count", expected.event_count),
                         ("batch_fingerprint", expected.fingerprint)):
        if receipt.get(field) != value:
            return f"{field} is {receipt.get(field)!r}, expected {value!r}"
    new, duplicates = receipt.get("new_events"), receipt.get("duplicate_events")
    if not (isinstance(new, int) and isinstance(duplicates, int) and new >= 0 and duplicates >= 0
            and new + duplicates == expected.event_count):
        return f"new_events {new} + duplicate_events {duplicates} != {expected.event_count}"
    return None


def retry_after(response: httpx.Response) -> float:
    try:
        return max(0.0, float(response.headers["Retry-After"]))
    except (KeyError, ValueError):
        return RETRY_AFTER_DEFAULT_SECONDS
