from sqlalchemy import create_engine

from app.config import DATABASE_URL

# One engine per process. Each replica gets its own pool; all coordination
# between replicas happens inside Postgres (constraints and advisory locks),
# never in process memory.
engine = create_engine(DATABASE_URL, pool_size=10, max_overflow=10, pool_pre_ping=True)
