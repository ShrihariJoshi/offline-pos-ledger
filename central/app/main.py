from fastapi import FastAPI
from pydantic import BaseModel, Field
from sqlalchemy import text

from app.config import REPLICA_ID
from app.db import engine
from app.ledger import ingest_batch

app = FastAPI(title="Offline-first POS ledger")


class Batch(BaseModel):
    store_id: str
    events: list[dict] = Field(min_length=1, max_length=1000)


@app.get("/health")
def health() -> dict:
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "ok", "replica": REPLICA_ID}


@app.post("/events/batch")
def post_batch(batch: Batch) -> dict:
    return {"replica": REPLICA_ID, "results": ingest_batch(engine, batch.store_id, batch.events)}


@app.get("/stores/{store_id}/totals")
def get_totals(store_id: str) -> list[dict]:
    with engine.connect() as conn:
        rows = conn.execute(
            text("""
                SELECT business_date, sales_minor, returns_minor, voids_minor,
                       adjustments_minor, net_minor
                FROM store_day_totals
                WHERE store_id = :store_id
                ORDER BY business_date
            """),
            {"store_id": store_id},
        ).mappings()
        return [dict(row) for row in rows]
