"""T3: parse the POS values. Every function raises ValueError for a value it can't accept."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
from zoneinfo import ZoneInfo
import re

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
    local_ts = ts.astimezone(TZ)
    shifted = local_ts - dt.timedelta(hours=4)

    return shifted.date()

def parse_decimal(text: str) -> Decimal:
    if not isinstance(text, str):
        raise ValueError("Invalid number")

    if not re.fullmatch(r"-?[0-9]+([.,][0-9]+)?", text):
        raise ValueError("Invalid number")

    return Decimal(text.replace(",", "."))


def parse_qty(text: str, unit: str) -> Decimal:
    qty = parse_decimal(text)

    if qty == 0:
        raise ValueError("Quantity can't be zero")

    if unit == "pcs" and qty != qty.to_integral_value():
        raise ValueError("Quantity must be a whole number")

    return qty


def parse_price(text: str) -> Decimal:
    price = parse_decimal(text)

    if price <= 0:
        raise ValueError("Price must be positive")

    return price


def parse_discount(text: str) -> Decimal:
    if text == "":
        return Decimal("0")

    if text.endswith("%"):
        discount = parse_decimal(text[:-1]) / 100
    else:
        discount = parse_decimal(text)

    if discount < 0 or discount >= 1:
        raise ValueError("Invalid discount")

    return discount
