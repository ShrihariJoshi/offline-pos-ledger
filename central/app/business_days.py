"""Store-local business days: versioned settings, the day calendar, and what ingestion records.

Business date D opens at business_day_start local time on D and closes when D+1 opens.
`python -m app.business_days STORE TIMEZONE CURRENCY HH:MM YYYY-MM-DD` adds a settings version.
"""
import sys
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Connection

from app import config, db


class StoreNotConfigured(Exception):
    pass


@dataclass(frozen=True)
class SettingsVersion:
    version: int
    timezone: str
    currency: str
    business_day_start: time
    effective_from: date  # first business date it governs


def load_versions(conn: Connection, store_id: str) -> list[SettingsVersion]:
    rows = conn.execute(text("""
        SELECT version, timezone, currency, business_day_start, effective_from
        FROM store_settings_versions WHERE store_id = :store_id ORDER BY version
    """), {"store_id": store_id}).mappings()
    return [SettingsVersion(**row) for row in rows]


def version_for(day: date, versions: list[SettingsVersion]) -> SettingsVersion:
    return [v for v in versions if v.effective_from <= day][-1]


def opens_at(day: date, versions: list[SettingsVersion]) -> datetime:
    """The instant day D opens, which is also when D-1 closes."""
    settings = version_for(day, versions)
    if day == settings.effective_from and settings != versions[0]:
        settings = version_for(day - timedelta(days=1), versions)  # the old settings close their last day
    local = datetime.combine(day, settings.business_day_start, ZoneInfo(settings.timezone))
    return local.astimezone(timezone.utc)


def business_date(instant: datetime, versions: list[SettingsVersion]) -> date:
    utc_date = instant.astimezone(timezone.utc).date()
    return next(day for day in (utc_date + timedelta(days=n) for n in (1, 0, -1, -2, -3))
                if opens_at(day, versions) <= instant)


def database_now(conn: Connection) -> datetime:
    """The one clock that decides what is on time: PostgreSQL's, shared by every replica and worker."""
    return conn.execute(text("SELECT clock_timestamp()")).scalar_one()


def lock_settings(conn: Connection, store_id: str, mode: str = "pg_advisory_xact_lock_shared") -> None:
    conn.execute(text(f"SELECT {mode}(hashtext('store_settings'), hashtext(:store_id))"), {"store_id": store_id})


def lock_days(conn: Connection, store_id: str, days: set[date], versions: list[SettingsVersion]) -> None:
    """Creates the rows that are missing and share-locks them until commit, in date order.

    The close worker locks the same row exclusively, so a day cannot start closing while a batch
    that belongs to it is still being stored.
    """
    rows = [{"store_id": store_id, "day": day, "version": version_for(day, versions).version,
             "opens": opens_at(day, versions), "closes": opens_at(day + timedelta(days=1), versions)}
            for day in sorted(days)]
    conn.execute(text("""
        INSERT INTO store_business_days (store_id, business_date, settings_version, opens_at, scheduled_close_at)
        VALUES (:store_id, :day, :version, :opens, :closes)
        ON CONFLICT DO NOTHING
    """), rows)
    conn.execute(text("""
        SELECT 1 FROM store_business_days WHERE store_id = :store_id AND business_date = ANY(:days)
        ORDER BY business_date FOR SHARE
    """), {"store_id": store_id, "days": sorted(days)})


@dataclass(frozen=True)
class Receipt:
    """Taken once the day locks are held: when the batch was accepted and which days that puts it in."""
    versions: list[SettingsVersion]
    received_at: datetime
    horizon: datetime  # events dated after this are beyond the clock-skew tolerance


def accept(conn: Connection, store_id: str, occurred: list[datetime]) -> Receipt:
    """Locks every business day this batch's financial events touch, plus the current one.

    The store's receipt lock, held until commit, makes its batches commit in the order they are accepted.
    """
    conn.execute(text("SELECT pg_advisory_xact_lock(hashtext('store_receipts'), hashtext(:store_id))"),
                 {"store_id": store_id})
    lock_settings(conn, store_id)
    versions = load_versions(conn, store_id)
    if not versions:
        raise StoreNotConfigured(f"no settings for {store_id}")
    now = database_now(conn)
    horizon = now + timedelta(seconds=config.FUTURE_EVENT_TOLERANCE_SECONDS)
    days = {business_date(at, versions) for at in occurred if at <= horizon}
    days.add(business_date(now, versions))
    lock_days(conn, store_id, days, versions)
    received_at = database_now(conn)
    if business_date(received_at, versions) not in days:  # the day changed while waiting for the locks
        lock_days(conn, store_id, {business_date(received_at, versions)}, versions)
    return Receipt(versions, received_at, horizon)


def record_context(conn: Connection, store_id: str, batch_id: UUID, receipt: Receipt, events: list[tuple]) -> None:
    """`events` are (event, referenced sale id) for the financial events this batch stored first."""
    if not events:
        return
    seq = conn.execute(text("SELECT nextval('financial_receipt_seq')")).scalar_one()
    rows = []
    for event, referenced in events:
        economic = business_date(event.occurred_at, receipt.versions)
        rows.append({"event_id": event.event_id, "store_id": store_id, "first_batch_id": batch_id,
                     "first_received_at": receipt.received_at,
                     "settings_version": version_for(economic, receipt.versions).version,
                     "economic_business_date": economic,
                     "received_business_date": business_date(receipt.received_at, receipt.versions),
                     "referenced_event_id": referenced, "receipt_seq": seq,
                     "future_timestamp": event.occurred_at > receipt.horizon})
    conn.execute(db.financial_event_context.insert(), rows)


def add_settings_version(conn: Connection, store_id: str, tz: str, currency: str, business_day_start: time,
                         effective_from: date) -> int:
    """A change takes effect when a future business date opens, after every day already in use."""
    ZoneInfo(tz)  # raises on an unknown timezone
    lock_settings(conn, store_id, "pg_advisory_xact_lock")
    versions = load_versions(conn, store_id)
    if not versions:
        effective_from = date.min  # a new store: its first version covers all dates
    else:
        latest_used = conn.execute(text("SELECT max(business_date) FROM store_business_days WHERE store_id = :s"),
                                   {"s": store_id}).scalar()
        today = business_date(database_now(conn), versions)
        if effective_from <= max(today, latest_used or today):
            raise ValueError(f"effective_from must be after {max(today, latest_used or today)}")
    number = len(versions) + 1
    conn.execute(text("""
        INSERT INTO store_settings_versions (store_id, version, timezone, currency, business_day_start, effective_from)
        VALUES (:store_id, :version, :tz, :currency, :start, :effective_from)
    """), {"store_id": store_id, "version": number, "tz": tz, "currency": currency, "start": business_day_start,
           "effective_from": effective_from})
    return number


if __name__ == "__main__":
    store, tz, currency, start, effective = sys.argv[1:]
    with db.engine.begin() as connection:
        print(add_settings_version(connection, store, tz, currency, time.fromisoformat(start),
                                   date.fromisoformat(effective)))
