import os

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://pos:pos@localhost:5432/ledger"
)
# Identifies which replica answered; useful when the harness targets both.
REPLICA_ID = os.environ.get("REPLICA_ID", "local")
