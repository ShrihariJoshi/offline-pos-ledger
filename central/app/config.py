import json
import os
from dataclasses import dataclass
from datetime import time

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://central:central@localhost:5434/central"
)
REPLICA_ID = os.environ.get("REPLICA_ID", "local")
# "STORE-001:token-a,STORE-002:token-b": which store edge may upload for which store.
STORE_TOKENS = {
    token: store_id
    for store_id, token in (
        pair.split(":", 1) for pair in os.environ.get("STORE_TOKENS", "").split(",") if pair
    )
}
MAX_BATCH_EVENTS = 1000


@dataclass(frozen=True)
class StoreSettings:
    timezone: str
    currency: str
    business_day_start: time = time(2, 0)


# '{"STORE-001": {"timezone": "Asia/Kolkata", "currency": "INR"}}'; business_day_start defaults to 02:00.
# Read once, by migration 0003, to create version 1 of each store's settings in the database.
STORE_SETTINGS = {
    store_id: StoreSettings(s["timezone"], s["currency"], time.fromisoformat(s.get("business_day_start", "02:00")))
    for store_id, s in json.loads(os.environ.get("STORE_SETTINGS", "{}")).items()
}
SALES_LEDGER_POLL_SECONDS = float(os.environ.get("SALES_LEDGER_POLL_SECONDS", "1"))
BUSINESS_DAY_CLOSE_POLL_SECONDS = float(os.environ.get("BUSINESS_DAY_CLOSE_POLL_SECONDS", "5"))
# How far ahead of Central's clock a terminal may date an event (clock drift). Later events are kept and
# rejected as FUTURE_EVENT_TIMESTAMP, so a wrong clock cannot open or post to a future business day.
FUTURE_EVENT_TOLERANCE_SECONDS = int(os.environ.get("FUTURE_EVENT_TOLERANCE_SECONDS", "300"))
# A day CLOSING for longer than this is reported as stalled. It keeps waiting: nothing is force-closed.
CLOSE_STALL_WARNING_SECONDS = int(os.environ.get("CLOSE_STALL_WARNING_SECONDS", "300"))
