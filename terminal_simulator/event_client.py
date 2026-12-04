import asyncio
import time
from dataclasses import dataclass

import httpx

# What the terminal can know about one event after submitting it.
STORED = "stored"        # 200/201: the edge has durably stored it
REJECTED = "rejected"    # 4xx: the edge refused it; retrying the same event cannot help
FAILED = "failed"        # no connection, or 5xx: definitely not stored by this request
AMBIGUOUS = "ambiguous"  # sent, but no answer: it may or may not have been stored


@dataclass
class Submission:
    event_id: str
    outcome: str
    status: int | None
    attempts: int
    latency_ms: float  # of the last attempt


class EventClient:
    """Submits one event per request. Only an ambiguous outcome is retried, always with the same event."""

    def __init__(self, http: httpx.AsyncClient, token: str, max_attempts: int = 3):
        self.http = http
        self.headers = {"Authorization": f"Bearer {token}"}
        self.max_attempts = max_attempts

    async def submit(self, event: dict) -> Submission:
        for attempt in range(1, self.max_attempts + 1):
            started = time.perf_counter()
            outcome, status = await self.attempt(event)
            latency_ms = (time.perf_counter() - started) * 1000
            if outcome != AMBIGUOUS or attempt == self.max_attempts:
                return Submission(event["event_id"], outcome, status, attempt, latency_ms)
            await asyncio.sleep(0.1 * 2 ** attempt)

    async def attempt(self, event: dict) -> tuple[str, int | None]:
        try:
            response = await self.http.post("/api/v1/events", json=event, headers=self.headers)
        except (httpx.ConnectError, httpx.ConnectTimeout):
            return FAILED, None
        except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError):
            return AMBIGUOUS, None
        if response.status_code in (200, 201):
            return STORED, response.status_code
        if response.status_code >= 500:
            return FAILED, response.status_code
        return REJECTED, response.status_code
