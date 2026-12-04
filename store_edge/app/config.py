import os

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
