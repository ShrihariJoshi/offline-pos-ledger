import logging

from datetime import date

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.auth import authenticated_store
from app.batch_ingestion import BatchConflict, EventConflict, ingest_batch
from app.business_days import StoreNotConfigured
from app.config import REPLICA_ID
from app.db import engine
from app import reports
from app.schemas import BatchReceipt, EventBatch

log = logging.getLogger("uvicorn.error")

app = FastAPI(title="Central ingestion")


@app.exception_handler(SQLAlchemyError)
def database_unavailable(request: Request, exc: SQLAlchemyError) -> JSONResponse:
    log.error("database error on %s: %s", REPLICA_ID, type(exc).__name__)
    return JSONResponse({"detail": "database unavailable, batch not stored"}, status_code=503)


@app.post("/api/v1/events/batch", status_code=201)
def upload_batch(batch: EventBatch, store_id: str = Depends(authenticated_store)) -> BatchReceipt:
    if batch.store_id != store_id:
        raise HTTPException(403, f"this token uploads for {store_id}, not {batch.store_id}")
    try:
        return ingest_batch(engine, batch)
    except EventConflict as exc:
        raise HTTPException(409, {"error": "event_id_conflict", "event_ids": exc.event_ids})
    except BatchConflict as exc:
        raise HTTPException(409, {"error": "batch_id_conflict", "detail": str(exc)})
    except StoreNotConfigured as exc:
        raise HTTPException(503, str(exc))  # the edge keeps the batch and retries


@app.get("/api/v1/stores/{store_id}/daily-totals")
def daily_totals(store_id: str, from_date: date = Query(alias="from"), to_date: date = Query(alias="to"),
                 authenticated: str = Depends(authenticated_store)) -> dict:
    if store_id != authenticated:
        raise HTTPException(403, f"this token reads {authenticated}, not {store_id}")
    if from_date > to_date:
        raise HTTPException(422, "from is after to")
    with engine.connect() as conn:
        return reports.daily_totals(conn, store_id, from_date, to_date)


@app.get("/api/v1/stores/{store_id}/business-days/{business_date}")
def business_day(store_id: str, business_date: date, authenticated: str = Depends(authenticated_store)) -> dict:
    if store_id != authenticated:
        raise HTTPException(403, f"this token reads {authenticated}, not {store_id}")
    with engine.connect() as conn:
        day = reports.business_day(conn, store_id, business_date)
    if day is None:
        raise HTTPException(404, f"no business day {business_date} for {store_id}")
    return day


@app.get("/metrics")
def metrics() -> dict:
    """Operators only: central-lb does not route it, so store edges cannot read other stores' numbers."""
    with engine.connect() as conn:
        return {"replica": REPLICA_ID, "sales_ledger": reports.sales_ledger_metrics(conn),
                "business_days": reports.business_day_metrics(conn)}


@app.get("/health/live")
def live() -> dict:
    return {"status": "ok", "replica": REPLICA_ID}


@app.get("/health/ready")
def ready() -> dict:
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "ready", "replica": REPLICA_ID}
