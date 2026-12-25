"""T7: the daily report that operations reads every morning."""
from __future__ import annotations

import datetime as dt


def build_report(conn, business_date: dt.date, expected: list[str], files: dict) -> dict:
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT store_id, rows_loaded, rows_rejected, duplicates
                FROM urbancart.load_audit
                WHERE business_date = %s
                ORDER BY store_id
            """, (business_date,))

            stores = cur.fetchall()

            loaded_stores = []
            rows_loaded = 0
            rows_rejected = 0
            duplicates = 0

            for store_id, loaded, rejected, duplicate in stores:
                loaded_stores.append(store_id)
                rows_loaded += loaded
                rows_rejected += rejected
                duplicates += duplicate

            cur.execute("""
                SELECT reason, COUNT(*)
                FROM urbancart.rejects
                WHERE business_date = %s
                GROUP BY reason
                ORDER BY reason
            """, (business_date,))

            rejects_by_reason = dict(cur.fetchall())

            cur.execute("""
                SELECT COALESCE(SUM(net_amount), 0)
                FROM urbancart.daily_store_sales
                WHERE business_date = %s
            """, (business_date,))

            net_amount = cur.fetchone()[0]

        missing_stores = []

        for store_id in expected:
            if store_id not in loaded_stores:
                missing_stores.append(store_id)

        ignored_files = []

        for store_id, path in files.items():
            if store_id not in expected:
                ignored_files.append(path.name)

        conn.commit()

        return {
            "business_date": business_date.isoformat(),
            "expected_stores": sorted(expected),
            "loaded_stores": sorted(loaded_stores),
            "missing_stores": sorted(missing_stores),
            "ignored_files": sorted(ignored_files),
            "rows_loaded": rows_loaded,
            "rows_rejected": rows_rejected,
            "duplicates": duplicates,
            "rejects_by_reason": rejects_by_reason,
            "net_amount": f"{net_amount:.2f}"
        }

    except Exception:
        conn.rollback()
        raise