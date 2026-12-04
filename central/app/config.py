import os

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
