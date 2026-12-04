import logging

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.auth import authenticated_store
from app.batch_ingestion import BatchConflict, EventConflict, ingest_batch
from app.config import REPLICA_ID
from app.db import engine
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


@app.get("/health/live")
def live() -> dict:
    return {"status": "ok", "replica": REPLICA_ID}


@app.get("/health/ready")
def ready() -> dict:
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "ready", "replica": REPLICA_ID}
