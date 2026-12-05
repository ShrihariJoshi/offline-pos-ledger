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
# Migration 0003 and `python -m app.seed_stores` create version 1 of each store's settings from it.
STORE_SETTINGS = {
    store_id: StoreSettings(s["timezone"], s["currency"], time.fromisoformat(s.get("business_day_start", "02:00")))
    for store_id, s in json.loads(os.environ.get("STORE_SETTINGS", "{}")).items()
}
# Development and harness only: DEV_STORE_COUNT=300 also provisions STORE-001..STORE-300 (Asia/Kolkata, INR)
# with the test tokens dev-store-token-001..300. Real stores come only from STORE_TOKENS and STORE_SETTINGS.
for n in range(1, int(os.environ.get("DEV_STORE_COUNT", "0")) + 1):
    STORE_TOKENS.setdefault(f"dev-store-token-{n:03d}", f"STORE-{n:03d}")
    STORE_SETTINGS.setdefault(f"STORE-{n:03d}", StoreSettings("Asia/Kolkata", "INR"))
SALES_LEDGER_POLL_SECONDS = float(os.environ.get("SALES_LEDGER_POLL_SECONDS", "1"))
BUSINESS_DAY_CLOSE_POLL_SECONDS = float(os.environ.get("BUSINESS_DAY_CLOSE_POLL_SECONDS", "5"))
# How far ahead of Central's clock a terminal may date an event (clock drift). Later events are kept and
# rejected as FUTURE_EVENT_TIMESTAMP, so a wrong clock cannot open or post to a future business day.
FUTURE_EVENT_TOLERANCE_SECONDS = int(os.environ.get("FUTURE_EVENT_TOLERANCE_SECONDS", "300"))
# A day CLOSING for longer than this is reported as stalled. It keeps waiting: nothing is force-closed.
CLOSE_STALL_WARNING_SECONDS = int(os.environ.get("CLOSE_STALL_WARNING_SECONDS", "300"))
# Central's Ed25519 permit-signing key (base64 of its 32 secret bytes) and the id store edges know it by.
GIFT_CARD_SIGNING_KEY = os.environ.get("GIFT_CARD_SIGNING_KEY", "")
GIFT_CARD_KEY_ID = os.environ.get("GIFT_CARD_KEY_ID", "central-1")
# Back-office calls (issuing cards and funding) use this token; store tokens cannot.
OPERATOR_TOKEN = os.environ.get("OPERATOR_TOKEN", "")
# Each store edge's registered Ed25519 public key, for the redemptions it signs: "STORE-001:<base64>,...".
STORE_EDGE_KEYS = dict(pair.split(":", 1) for pair in os.environ.get("STORE_EDGE_KEYS", "").split(",") if pair)
