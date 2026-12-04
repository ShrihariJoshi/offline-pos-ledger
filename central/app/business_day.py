from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from app.config import BUSINESS_TIMEZONE

DAY_CLOSE = timedelta(hours=2)


def business_date(occurred_at: datetime) -> date:
    local = occurred_at.astimezone(ZoneInfo(BUSINESS_TIMEZONE))
    return (local - DAY_CLOSE).date()
