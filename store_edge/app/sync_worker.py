"""Uploads pending events to central, one batch at a time. Run with: python -m app.sync_worker"""
import random
import signal
import time

import httpx
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from app import config, db, sync_repository
from app.central_client import ACKNOWLEDGED, BLOCK, PAUSE, RETRY, CentralClient, UploadResult
from app.observability import configure_logging

log = configure_logging("store_sync")

FIRST_BACKOFF_SECONDS = 2


class SyncWorker:
    def __init__(self, engine: Engine, central: CentralClient, worker_id: str, *, store_id: str = config.STORE_ID,
                 max_events: int = config.SYNC_BATCH_MAX_EVENTS, max_bytes: int = config.SYNC_BATCH_MAX_BYTES,
                 lease_seconds: float = config.SYNC_LEASE_SECONDS,
                 max_backoff_seconds: float = config.SYNC_MAX_BACKOFF_SECONDS):
        self.engine = engine
        self.central = central
        self.worker_id = worker_id
        self.store_id = store_id
        self.max_events = max_events
        self.max_bytes = max_bytes
        self.lease_seconds = lease_seconds
        self.max_backoff_seconds = max_backoff_seconds

    def recover(self) -> None:
        """Run once at start: batches this worker id held when it stopped become due immediately."""
        with self.engine.begin() as conn:
            released = sync_repository.release_own_leases(conn, self.worker_id)
        log.info("sync worker started, %d batches resumed", released,
                 extra={"store_id": self.store_id, "worker_id": self.worker_id})

    def step(self) -> str:
        """Uploads at most one batch. Returns 'idle', an upload action, or 'database_unavailable'."""
        try:
            batch = self.claim()
            if batch is None:
                return "idle"
            with self.engine.connect() as conn:
                events = sync_repository.batch_events(conn, batch.batch_id)

            # No transaction or lock is open during the HTTP request.
            started = time.monotonic()
            result = self.central.upload(batch.batch_id, batch.store_id, batch.fingerprint, events)
            upload_ms = int((time.monotonic() - started) * 1000)

            self.record(batch, result, upload_ms)
            return result.action
        except SQLAlchemyError as exc:
            log.error("store database unavailable", extra={"store_id": self.store_id, "worker_id": self.worker_id,
                                                           "error_category": type(exc).__name__})
            return "database_unavailable"

    def claim(self):
        """Leases the oldest due batch, or freezes a new one if none is unfinished; commits before returning."""
        with self.engine.begin() as conn:
            batch = sync_repository.oldest_eligible_batch(conn)
            if batch is not None:
                batch_id = batch.batch_id
            elif sync_repository.has_unacknowledged_batch(conn):
                return None  # uploading elsewhere or backing off: one batch at a time per store
            else:
                batch_id = sync_repository.create_batch(conn, self.store_id, self.max_events, self.max_bytes)
                if batch_id is None:
                    return None
            return sync_repository.lease_batch(conn, batch_id, self.worker_id, self.lease_seconds)

    def record(self, batch, result: UploadResult, upload_ms: int) -> None:
        context = {"store_id": batch.store_id, "batch_id": batch.batch_id, "event_count": batch.event_count,
                   "attempt_count": batch.attempt_count, "worker_id": self.worker_id, "duration_ms": upload_ms}
        with self.engine.begin() as conn:
            if result.action == ACKNOWLEDGED:
                sync_repository.mark_acknowledged(conn, batch.batch_id, upload_ms)
                log.info("batch delivered", extra={**context, "outcome": "acknowledged"})
                return
            if result.action == BLOCK:
                status, delay = "BLOCKED", 0.0
            elif result.action == PAUSE:
                status, delay = "READY", self.max_backoff_seconds
            else:
                status, delay = "READY", result.retry_after or self.backoff(batch.attempt_count)
            sync_repository.release_batch(conn, batch.batch_id, self.worker_id, status, result.error,
                                          delay, upload_ms)
        category = result.error.split(":")[0]
        level = log.warning if result.action == RETRY else log.error  # pause and block need a person
        level("batch not delivered", extra={**context, "outcome": result.action, "error_category": category})

    def backoff(self, attempt: int) -> float:
        """2, 4, 8, 16 ... seconds, capped, with jitter so many stores do not retry in step."""
        ceiling = min(self.max_backoff_seconds, FIRST_BACKOFF_SECONDS * 2 ** (attempt - 1))
        return ceiling / 2 + random.uniform(0, ceiling / 2)


def main() -> None:
    if not config.SYNC_ENABLED:
        log.info("sync disabled", extra={"store_id": config.STORE_ID})
        signal.pause()  # stay up until stopped, so the restart policy does not loop
    http = httpx.Client(base_url=config.CENTRAL_BASE_URL, timeout=config.SYNC_HTTP_TIMEOUT_SECONDS)
    worker = SyncWorker(db.engine, CentralClient(http, config.CENTRAL_API_TOKEN), config.SYNC_WORKER_ID)
    worker.recover()
    while True:
        if worker.step() not in (ACKNOWLEDGED, BLOCK):
            time.sleep(config.SYNC_POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
