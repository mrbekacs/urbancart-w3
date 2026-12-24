"""T3: parse the POS values. Every function raises ValueError for a value it can't accept."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Tashkent")


def parse_sold_at(text: str) -> dt.datetime:
    formats = ["%Y-%m-%d %H:%M:%S", "%d.%m.%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z"]

    for fmt in formats:
        try:
            ts = dt.datetime.strptime(text, fmt)

            if ts.tzinfo is None:
                return ts.replace(tzinfo=TZ)

            return ts.astimezone(TZ)
        except ValueError:
            continue

    raise ValueError("Invalid timestamp")


def business_date_of(ts: dt.datetime) -> dt.date:
    """The business day of a timestamp: it runs from 04:00 to 03:59:59 next day, Tashkent time."""
    raise NotImplementedError


def parse_decimal(text: str) -> Decimal:
    """'12500' -> 12500, '0,848' -> 0.848, '-2' -> -2. Anything else -> ValueError."""
    raise NotImplementedError


def parse_qty(text: str, unit: str) -> Decimal:
    """Not 0; a whole number when unit == 'pcs'. Negative = refund."""
    raise NotImplementedError


def parse_price(text: str) -> Decimal:
    """Greater than 0."""
    raise NotImplementedError


def parse_discount(text: str) -> Decimal:
    """'' -> 0, '0.15' / '0,15' / '15%' -> 0.15. Must be >= 0 and < 1."""
    raise NotImplementedError
