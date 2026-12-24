"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import datetime as dt
from pathlib import Path
import re
import csv


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    folder = Path(landing_dir) / "sales" / business_date.isoformat()

    if not folder.is_dir():
        return {}

    selected = {}
    versions = {}

    for path in folder.iterdir():
        if not path.is_file() or path.stat().st_size == 0:
            continue

        match = re.fullmatch(r"([a-z0-9]+)(?:_v([0-9]+))?\.csv", path.name, re.IGNORECASE)

        if match is None:
            continue

        store_id = match.group(1).upper()
        version = int(match.group(2) or 1)

        if store_id not in versions or version > versions[store_id]:
            versions[store_id] = version
            selected[store_id] = path

    return selected


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    expected = []

    path = Path(landing_dir) / "stores.csv"

    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            opened = dt.date.fromisoformat(row["opened_on"])
            closed = row["closed_on"]

            if opened <= business_date:
                if not closed or business_date < dt.date.fromisoformat(closed):
                    expected.append(row["store_id"].upper())

    return sorted(expected)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    expected = expected_stores(landing_dir, business_date)
    files = list_sales_files(landing_dir, business_date)

    if not expected:
        return True

    arrived = 0

    for store_id in expected:
        if store_id in files:
            arrived +=1

    return arrived / len(expected) >= min_share
