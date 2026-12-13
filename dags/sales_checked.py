import csv
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable

TZ = "Europe/Moscow"
SOURCE = Path("/opt/airflow/incoming")
STORES = ("store_01", "store_02")
DB_RETRIES = 2
DB_RETRY_DELAY = timedelta(minutes=1)
FIELDS = (
    "store_id", "receipt_id", "line_no", "sold_at",
    "category", "quantity", "unit_price_minor",
)


def _upsert_attempt_status(cursor, day: str, status: str, reason: str | None) -> None:
    cursor.executemany(
        """
        INSERT INTO mart.daily_sales_status (
            sale_date, store_id, last_attempt_status, attempted_at, reason
        )
        VALUES (%s, %s, %s, now(), %s)
        ON CONFLICT (sale_date, store_id) DO UPDATE
        SET last_attempt_status = EXCLUDED.last_attempt_status,
            attempted_at = EXCLUDED.attempted_at,
            reason = EXCLUDED.reason
        """,
        [(day, store, status, reason) for store in STORES],
    )


def record_failed_attempt(context) -> None:
    interval_start = context.get("data_interval_start")
    task_instance = context.get("task_instance") or context.get("ti")
    if interval_start is None or task_instance is None:
        raise ValueError("Failure callback is missing run date or task instance")

    day = pendulum.instance(interval_start).in_timezone(TZ).to_date_string()
    reason = (
        f"task_id={task_instance.task_id} "
        f"error={context.get('exception')!r}"
    )
    hook = PostgresHook(postgres_conn_id="lab_warehouse")
    with hook.get_conn() as connection, connection.cursor() as cursor:
        _upsert_attempt_status(cursor, day, "failed", reason)


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TZ),
    start_date=pendulum.datetime(2026, 9, 7, tz=TZ),
    end_date=pendulum.datetime(2026, 11, 1, tz=TZ),
    catchup=False,
    max_active_runs=1,
    tags=["lab"],
    doc_md="""
### Повторы и восстановление

- Ошибки PostgreSQL в задачах DAG повторяются до двух раз с интервалом в минуту.
- Отсутствующий или некорректный CSV, дубликат и ошибки значений завершают
  задачу без автоматического повтора. Сначала исправьте источник.
- После появления файла очистите `locate_files` и downstream-задачи этого
  запуска. После исправления CSV очистите `load_staging` и downstream-задачи,
  чтобы заново загрузить staging.
- После исчерпания повторов PostgreSQL восстановите доступ к БД и очистите
  неуспешную задачу вместе с downstream-задачами того же запуска.
- Запись статуса через failure callback не является отдельной конечной задачей
  и не меняет неуспешное состояние DAG.
""",
)
def sales_checked():
    @task(
        on_failure_callback=record_failed_attempt,
        retries=DB_RETRIES,
        retry_delay=DB_RETRY_DELAY,
    )
    def locate_files() -> str:
        start = get_current_context()["data_interval_start"]
        if start is None:
            raise AirflowFailException("Use backfill with a data interval")
        day = pendulum.instance(start).in_timezone(TZ).to_date_string()
        hook = PostgresHook(postgres_conn_id="lab_warehouse")
        with hook.get_conn() as connection, connection.cursor() as cursor:
            _upsert_attempt_status(cursor, day, "processing", None)

        missing = [store for store in STORES
                   if not (SOURCE / day / f"{store}.csv").is_file()]
        if missing:
            details = ", ".join(
                f"store_id={store} filename={store}.csv" for store in missing
            )
            raise AirflowFailException(
                f"sale_date={day} rule=missing_file {details}"
            )
        return day

    @task(
        on_failure_callback=record_failed_attempt,
        retries=DB_RETRIES,
        retry_delay=DB_RETRY_DELAY,
    )
    def load_staging(day: str) -> str:
        rows = []
        for store in STORES:
            path = SOURCE / day / f"{store}.csv"
            try:
                source_file = path.open(encoding="utf-8", newline="")
            except FileNotFoundError as exc:
                raise AirflowFailException(
                    f"sale_date={day} store_id={store} "
                    f"rule=missing_file filename={path.name}"
                ) from exc
            with source_file as file:
                reader = csv.DictReader(file)
                actual_fields = tuple(reader.fieldnames or ())
                if actual_fields != FIELDS:
                    raise AirflowFailException(
                        f"sale_date={day} store_id={store} "
                        f"rule=csv_header_mismatch filename={path.name} "
                        f"expected={FIELDS!r} actual={actual_fields!r}"
                    )
                for row in reader:
                    line_number = reader.line_num
                    if None in row:
                        raise AirflowFailException(
                            f"sale_date={day} store_id={store} "
                            f"rule=extra_csv_fields filename={path.name} "
                            f"line={line_number}"
                        )
                    missing_fields = [
                        field for field, value in row.items() if value is None
                    ]
                    if missing_fields:
                        raise AirflowFailException(
                            f"sale_date={day} store_id={store} "
                            f"rule=missing_csv_values filename={path.name} "
                            f"line={line_number} fields={missing_fields!r}"
                        )

                    actual_store = row["store_id"]
                    if actual_store != store:
                        raise AirflowFailException(
                            f"sale_date={day} store_id={store} "
                            f"rule=store_id_mismatch filename={path.name} "
                            f"line={line_number} actual_store_id={actual_store}"
                        )

                    integer_values = {}
                    for field in ("line_no", "quantity", "unit_price_minor"):
                        try:
                            integer_values[field] = int(row[field])
                        except ValueError as exc:
                            rule = f"{field}_integer"
                            raise AirflowFailException(
                                f"sale_date={day} store_id={store} rule={rule} "
                                f"filename={path.name} line={line_number} "
                                f"{field}={row[field]!r}"
                            ) from exc

                    rows.append((
                        day,
                        actual_store,
                        row["receipt_id"],
                        integer_values["line_no"],
                        row["sold_at"],
                        row["category"],
                        integer_values["quantity"],
                        integer_values["unit_price_minor"],
                    ))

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

    @task(
        on_failure_callback=record_failed_attempt,
        retries=DB_RETRIES,
        retry_delay=DB_RETRY_DELAY,
    )
    def validate_keys(day: str) -> None:
        hook = PostgresHook(postgres_conn_id="lab_warehouse")
        duplicate = hook.get_first(
            """
            SELECT store_id, receipt_id, line_no, count(*) AS copies
            FROM staging.sales_lines
            WHERE sale_date = %s
            GROUP BY store_id, receipt_id, line_no
            HAVING count(*) > 1
            ORDER BY store_id, receipt_id, line_no
            LIMIT 1
            """,
            parameters=(day,),
        )
        if duplicate:
            store, receipt, line, copies = duplicate
            raise AirflowFailException(
                f"sale_date={day} store_id={store} rule=duplicate_key "
                f"receipt_id={receipt} line_no={line} copies={copies}"
            )

    @task(
        on_failure_callback=record_failed_attempt,
        retries=DB_RETRIES,
        retry_delay=DB_RETRY_DELAY,
    )
    def validate_values(day: str) -> None:
        hook = PostgresHook(postgres_conn_id="lab_warehouse")
        invalid = hook.get_first(
            """
            SELECT
                store_id,
                receipt_id,
                line_no,
                quantity,
                unit_price_minor,
                (sold_at AT TIME ZONE 'Europe/Moscow')::date AS local_date,
                CASE
                    WHEN quantity <= 0 THEN 'quantity_positive'
                    WHEN unit_price_minor < 0 THEN 'unit_price_nonnegative'
                    ELSE 'sold_at_local_date'
                END AS rule
            FROM staging.sales_lines
            WHERE sale_date = %s
              AND (
                  quantity <= 0
                  OR unit_price_minor < 0
                  OR (sold_at AT TIME ZONE 'Europe/Moscow')::date <> sale_date
              )
            ORDER BY store_id, receipt_id, line_no
            LIMIT 1
            """,
            parameters=(day,),
        )
        if invalid:
            store, receipt, line, quantity, price, local_date, rule = invalid
            raise AirflowFailException(
                f"sale_date={day} store_id={store} rule={rule} "
                f"receipt_id={receipt} line_no={line} quantity={quantity} "
                f"unit_price_minor={price} local_sold_date={local_date}"
            )

    @task(
        on_failure_callback=record_failed_attempt,
        retries=DB_RETRIES,
        retry_delay=DB_RETRY_DELAY,
    )
    def publish_day(day: str) -> None:
        hook = PostgresHook(postgres_conn_id="lab_warehouse")
        with hook.get_conn() as connection, connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM mart.daily_sales WHERE sale_date = %s",
                (day,),
            )
            cursor.execute(
                """
                WITH expected(store_id) AS (
                    VALUES (%s), (%s)
                )
                INSERT INTO mart.daily_sales (
                    sale_date, store_id, receipt_count, units, revenue_minor
                )
                SELECT
                    %s::date,
                    e.store_id,
                    count(DISTINCT s.receipt_id),
                    coalesce(sum(s.quantity), 0),
                    coalesce(sum(s.quantity::bigint * s.unit_price_minor), 0)
                FROM expected AS e
                LEFT JOIN staging.sales_lines AS s
                    ON s.store_id = e.store_id
                   AND s.sale_date = %s::date
                GROUP BY e.store_id
                """,
                (*STORES, day, day),
            )
            _upsert_attempt_status(cursor, day, "success", None)

    day = locate_files()
    staged_day = load_staging(day)
    keys_checked = validate_keys(staged_day)
    values_checked = validate_values(staged_day)
    published = publish_day(staged_day)
    keys_checked >> published
    values_checked >> published


sales_checked()
