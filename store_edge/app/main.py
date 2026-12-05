from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app import gift_cards, repository, sync_repository
from app.auth import authenticated_terminal
from app.config import STORE_ID
from app.db import engine
from app.ingestion import IdentityConflict, ingest
from app.observability import configure_logging, requests_by_status
from app.schemas import Receipt, RedemptionRequest, SignedClaims, TriggerRequest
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


@app.exception_handler(gift_cards.Refused)
def gift_card_refused(request: Request, exc: gift_cards.Refused) -> JSONResponse:
    return JSONResponse({"error": exc.code, "detail": exc.detail}, status_code=exc.status)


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


@app.post("/api/v1/gift-cards/permits", status_code=201, dependencies=[Depends(authenticated_terminal)])
def import_permit(permit: SignedClaims) -> dict:
    with engine.begin() as conn:
        return dict(gift_cards.import_permit(conn, permit.claims, permit.signature))


@app.post("/api/v1/gift-cards/triggers", status_code=201, dependencies=[Depends(authenticated_terminal)])
def create_trigger(request: TriggerRequest) -> dict:
    """The QR the customer shows: one payment, this store, this bill, five minutes."""
    with engine.begin() as conn:
        return gift_cards.create_trigger(conn, **request.model_dump())


@app.post("/api/v1/gift-cards/triggers/{trigger_id}/cancel", status_code=204,
          dependencies=[Depends(authenticated_terminal)])
def cancel_trigger(trigger_id: UUID) -> None:
    with engine.begin() as conn:
        gift_cards.cancel_trigger(conn, trigger_id)


@app.post("/api/v1/gift-cards/redemptions", status_code=201)
def redeem(request: RedemptionRequest, response: Response, terminal_id: str = Depends(authenticated_terminal)) -> dict:
    """Answers only after the redemption event has committed, so the till may hand over the goods."""
    with engine.begin() as conn:
        stored, duplicate = gift_cards.redeem(conn, terminal_id, request.event_id, request.terminal_sequence,
                                              request.trigger.claims, request.trigger.signature, request.user_ref,
                                              request.bill_id, request.bill_amount_minor, request.amount_minor)
    if duplicate:
        response.status_code = 200
    log.info("gift card redeemed offline", extra={"store_id": STORE_ID, "terminal_id": terminal_id,
                                                  "event_id": request.event_id,
                                                  "outcome": "duplicate" if duplicate else "stored"})
    return {"event_id": stored["event_id"], "status": "DURABLY_STORED", "duplicate": duplicate,
            "amount_minor": stored["payload"]["evidence"]["amount_minor"]}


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
        cards = gift_cards.inventory(conn)
    return {"store_id": STORE_ID, **stats, "sync": sync, "gift_cards": cards, "requests": dict(requests_by_status)}
