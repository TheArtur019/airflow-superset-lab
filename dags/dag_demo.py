import csv
import logging
from pathlib import Path

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

TZ = "Europe/Moscow"
SOURCE = Path("/opt/airflow/incoming")
STORES = ("store_01", "store_02")
FIELDS = (
    "store_id", "receipt_id", "line_no", "sold_at",
    "category", "quantity", "unit_price_minor",
)
LOG = logging.getLogger(__name__)


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TZ),
    start_date=pendulum.datetime(2026, 9, 7, tz=TZ),
    end_date=pendulum.datetime(2026, 11, 1, tz=TZ),
    catchup=False,
    max_active_runs=1,
    tags=["lab"],
)
def sales_demo():
    @task
    def locate_files() -> str:
        start = get_current_context()["data_interval_start"]
        if start is None:
            raise ValueError("Use backfill with a data interval")
        day = pendulum.instance(start).in_timezone(TZ).to_date_string()
        missing = [store for store in STORES
                   if not (SOURCE / day / f"{store}.csv").is_file()]
        if missing:
            raise FileNotFoundError(f"{day}: missing {', '.join(missing)}")
        return day

    @task
    def load_staging(day: str) -> str:
        rows = []
        for store in STORES:
            path = SOURCE / day / f"{store}.csv"
            with path.open(encoding="utf-8", newline="") as file:
                reader = csv.DictReader(file)
                if tuple(reader.fieldnames or ()) != FIELDS:
                    raise ValueError(f"{path.name}: unexpected header")
                for row in reader:
                    if (row["store_id"] != store or None in row
                            or None in row.values()):
                        raise ValueError(f"{path.name}: line {reader.line_num}")
                    rows.append((day, *(row[field] for field in FIELDS)))

        hook = PostgresHook(postgres_conn_id="lab_warehouse")
        with hook.get_conn() as connection, connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM staging.sales_lines WHERE sale_date = %s",
                (day,),
            )
            cursor.executemany(
                "INSERT INTO staging.sales_lines VALUES "
                "(%s, %s, %s, %s, %s, %s, %s, %s)",
                rows,
            )
        return day

    @task
    def count_rows(day: str) -> None:
        hook = PostgresHook(postgres_conn_id="lab_warehouse")
        result = hook.get_first(
            "SELECT count(*) FROM staging.sales_lines WHERE sale_date = %s",
            parameters=(day,),
        )
        LOG.info("sale_date=%s staging_rows=%s", day, result[0])

    count_rows(load_staging(locate_files()))


sales_demo()
