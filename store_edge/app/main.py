from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app import repository, sync_repository
from app.auth import authenticated_terminal
from app.config import STORE_ID
from app.db import engine
from app.ingestion import IdentityConflict, ingest
from app.observability import configure_logging, requests_by_status
from app.schemas import Receipt
from event_contract.envelope import EventEnvelope

log = configure_logging("store_edge")


app = FastAPI(title="Store Edge Server")


@app.middleware("http")
async def count_requests(request: Request, call_next):
    response = await call_next(request)
    requests_by_status[f"{request.method} {request.url.path} {response.status_code}"] += 1
    return response


@app.exception_handler(SQLAlchemyError)
def database_unavailable(request: Request, exc: SQLAlchemyError) -> JSONResponse:
    log.error("database error: %s", type(exc).__name__)
    return JSONResponse({"detail": "database unavailable, event not stored"}, status_code=503)


@app.post("/api/v1/events", status_code=201)
def submit_event(
    event: EventEnvelope, response: Response, terminal_id: str = Depends(authenticated_terminal)
) -> Receipt:
    if event.terminal_id != terminal_id or event.store_id != STORE_ID:
        raise HTTPException(403, f"terminal {terminal_id} of {STORE_ID} cannot submit this event")
    context = {"store_id": STORE_ID, "terminal_id": terminal_id, "event_id": event.event_id}
    try:
        receipt = ingest(engine, event)
    except IdentityConflict as exc:
        log.warning("identity conflict", extra={**context, "outcome": "conflict"})
        raise HTTPException(409, str(exc))

    if receipt.duplicate:
        response.status_code = 200
    log.info("event received", extra={**context, "outcome": "duplicate" if receipt.duplicate else "stored"})
    return receipt


@app.get("/health/live")
def live() -> dict:
    return {"status": "ok"}


@app.get("/health/ready")
def ready() -> dict:
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "ready", "store_id": STORE_ID}


@app.get("/metrics")
def metrics() -> dict:
    with engine.connect() as conn:
        stats = repository.event_stats(conn)
        sync = sync_repository.sync_stats(conn)
    return {"store_id": STORE_ID, **stats, "sync": sync, "requests": dict(requests_by_status)}
