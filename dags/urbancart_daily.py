"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report. Requirements: TASKS.md, T8-T10.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report

Useful imports (Airflow 3):
    import pendulum
    from airflow.sdk import DAG, task, Variable
    from airflow.exceptions import AirflowFailException
    from airflow.providers.standard.sensors.python import PythonSensor
    from airflow.providers.postgres.hooks.postgres import PostgresHook

Your pipeline code is the `urbancart` package in include/ (it's on PYTHONPATH):
    from urbancart import files, transform, warehouse, report
"""
from __future__ import annotations
from datetime import timedelta

import pendulum
from airflow.sdk import DAG

from contextlib import closing
from datetime import timedelta
from zoneinfo import ZoneInfo

import pendulum
from airflow.sdk import DAG, task, Variable, get_current_context
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.sensors.python import PythonSensor

def get_business_date():
    logical_date = get_current_context()["logical_date"]
    local_date = logical_date.astimezone(ZoneInfo("Asia/Tashkent"))

    return local_date.date() - timedelta(days=1)


def get_landing_dir():
    return Variable.get(
        "urbancart_landing_dir",
        default="/opt/airflow/data/landing"
    )


def get_warehouse_connection():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="urbancart_dw").get_conn()

def sales_ready_for_day():
    from urbancart import files

    business_date = get_business_date()
    landing_dir = get_landing_dir()

    min_share = float(
        Variable.get("urbancart_min_store_share", default="0.8")
    )

    return files.sales_ready(landing_dir, business_date, min_share)

with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz="Asia/Tashkent"),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz="Asia/Tashkent"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": timedelta(minutes=5)
    },
    tags=["urbancart"]
) as dag:
    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=sales_ready_for_day,
        mode="reschedule",
        poke_interval=600,
        timeout=10800
    )

    @task(task_id="create_tables")
    def initialize_tables():
        from urbancart import warehouse

        with closing(get_warehouse_connection()) as conn:
            warehouse.create_tables(conn)

    create_tables_task = initialize_tables()

    @task(task_id="load_sales")
    def load_daily_sales():
        from urbancart import files, transform, warehouse

        business_date = get_business_date()
        landing_dir = get_landing_dir()

        expected = files.expected_stores(landing_dir, business_date)
        sales_files = files.list_sales_files(landing_dir, business_date)
        catalog = transform.load_catalog(landing_dir)

        batches = {}
        rows_loaded = 0

        for store_id, path in sales_files.items():
            if store_id in expected:
                batch = transform.read_sales_file(
                    path, business_date, catalog
                )

                batches[store_id] = batch
                rows_loaded += len(batch.rows)

        with closing(get_warehouse_connection()) as conn:
            warehouse.load_sales(conn, business_date, batches)

        return {
            "business_date": business_date.isoformat(),
            "stores": len(batches),
            "rows_loaded": rows_loaded
        }

    load_sales_task = load_daily_sales()

    @task(task_id="check_quality", retries=0)
    def validate_quality():
        from urbancart import warehouse

        business_date = get_business_date()

        max_reject_rate = float(
            Variable.get("urbancart_max_reject_rate", default="0.05")
        )

        with closing(get_warehouse_connection()) as conn:
            problems = warehouse.check_quality(
                conn, business_date, max_reject_rate
            )

        if problems:
            raise AirflowFailException(", ".join(problems))

    check_quality_task = validate_quality()

    @task(task_id="build_daily_summary")
    def summarize_sales():
        from urbancart import warehouse

        business_date = get_business_date()

        with closing(get_warehouse_connection()) as conn:
            warehouse.build_daily_summary(conn, business_date)

    build_daily_summary_task = summarize_sales()

    @task(task_id="write_report")
    def write_daily_report():
        import json
        from pathlib import Path
        from urbancart import files, report

        business_date = get_business_date()
        landing_dir = get_landing_dir()

        reports_dir = Path(
            Variable.get(
                "urbancart_reports_dir",
                default="/opt/airflow/reports"
            )
        )

        expected = files.expected_stores(landing_dir, business_date)
        sales_files = files.list_sales_files(landing_dir, business_date)

        with closing(get_warehouse_connection()) as conn:
            daily_report = report.build_report(
                conn, business_date, expected, sales_files
            )

        reports_dir.mkdir(parents=True, exist_ok=True)

        report_path = reports_dir / f"{business_date.isoformat()}.json"

        with report_path.open("w", encoding="utf-8") as f:
            json.dump(daily_report, f, indent=2)

    write_report_task = write_daily_report()

    [wait_for_sales, create_tables_task] >> load_sales_task
    load_sales_task >> check_quality_task
    check_quality_task >> build_daily_summary_task
    build_daily_summary_task >> write_report_task
