import os
import socket

STORE_ID = os.environ.get("STORE_ID", "STORE-001")
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://edge:edge@localhost:5433/store_edge"
)
# "POS-001:token-a,POS-002:token-b" -> {"token-a": "POS-001", "token-b": "POS-002"}
TERMINAL_TOKENS = {
    token: terminal_id
    for terminal_id, token in (
        pair.split(":", 1) for pair in os.environ.get("TERMINAL_TOKENS", "").split(",") if pair
    )
}

# Synchronization worker
CENTRAL_BASE_URL = os.environ.get("CENTRAL_BASE_URL", "http://localhost:8080")
CENTRAL_API_TOKEN = os.environ.get("CENTRAL_API_TOKEN", "")
SYNC_ENABLED = os.environ.get("SYNC_ENABLED", "true").lower() == "true"
SYNC_WORKER_ID = os.environ.get("SYNC_WORKER_ID", socket.gethostname())
SYNC_POLL_INTERVAL_SECONDS = float(os.environ.get("SYNC_POLL_INTERVAL_SECONDS", "1"))
SYNC_BATCH_MAX_EVENTS = int(os.environ.get("SYNC_BATCH_MAX_EVENTS", "500"))
SYNC_BATCH_MAX_BYTES = int(os.environ.get("SYNC_BATCH_MAX_BYTES", str(1024 * 1024)))
SYNC_HTTP_TIMEOUT_SECONDS = float(os.environ.get("SYNC_HTTP_TIMEOUT_SECONDS", "30"))
SYNC_LEASE_SECONDS = float(os.environ.get("SYNC_LEASE_SECONDS", "60"))
SYNC_MAX_BACKOFF_SECONDS = float(os.environ.get("SYNC_MAX_BACKOFF_SECONDS", "300"))

# Gift cards: Central's public key verifies imported permits; this edge's own key signs what it accepts.
CENTRAL_PUBLIC_KEY = os.environ.get("CENTRAL_PUBLIC_KEY", "")
EDGE_SIGNING_KEY = os.environ.get("EDGE_SIGNING_KEY", "")
EDGE_KEY_ID = os.environ.get("EDGE_KEY_ID", f"{STORE_ID}-edge")
TRIGGER_TTL_SECONDS = 300
