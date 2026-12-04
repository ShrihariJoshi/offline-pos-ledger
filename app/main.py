from fastapi import FastAPI
from sqlalchemy import text

from app.config import REPLICA_ID
from app.db import engine

app = FastAPI(title="Offline-first POS ledger", version="0.1.0")


@app.get("/health")
def health() -> dict:
    # Sync endpoint on purpose: FastAPI runs it in a threadpool, and the
    # ledger code is easier to reason about without async DB sessions.
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "ok", "replica": REPLICA_ID}
