"""Provisions every store in STORE_SETTINGS that has no settings yet. Running it again changes nothing.

`python -m app.seed_stores` runs after `alembic upgrade head`. A store that already exists is left alone:
its settings change only through `python -m app.business_days`, from a future business date.
"""
from datetime import date

from sqlalchemy.engine import Engine

from app import config, db
from app.business_days import add_settings_version, load_versions, lock_settings


def seed_stores(engine: Engine) -> list[str]:
    added = []
    for store_id, settings in sorted(config.STORE_SETTINGS.items()):
        with engine.begin() as conn:
            lock_settings(conn, store_id, "pg_advisory_xact_lock")  # two seeds at once add a store once
            if load_versions(conn, store_id):
                continue
            add_settings_version(conn, store_id, settings.timezone, settings.currency,
                                 settings.business_day_start, date.min)
            added.append(store_id)
    return added


if __name__ == "__main__":
    added = seed_stores(db.engine)
    print({"stores_added": len(added), "first": added[:1], "last": added[-1:]})
