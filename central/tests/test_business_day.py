from datetime import date, datetime

from app.business_day import business_date


def test_sale_before_two_am_belongs_to_previous_day():
    assert business_date(datetime.fromisoformat("2026-12-01T01:59:00+05:30")) == date(2026, 11, 30)


def test_day_starts_at_two_am():
    assert business_date(datetime.fromisoformat("2026-12-01T02:00:00+05:30")) == date(2026, 12, 1)


def test_utc_timestamp_uses_store_time():
    assert business_date(datetime.fromisoformat("2026-11-30T21:00:00+00:00")) == date(2026, 12, 1)
