import os

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://pos:pos@localhost:5432/ledger"
)
REPLICA_ID = os.environ.get("REPLICA_ID", "local")
BUSINESS_TIMEZONE = os.environ.get("BUSINESS_TIMEZONE", "Asia/Kolkata")
