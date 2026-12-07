from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")
CONN_ID = "trino_shop"


def read_sql(name, day=None):
    sql = (SQL_DIR / name).read_text(encoding="utf-8")
    if day is not None:
        sql = sql.replace("{{ ds }}", day)
    return sql


def run_sql(name, day=None):
    TrinoHook(trino_conn_id=CONN_ID).run(read_sql(name, day), split_statements=True)


@dag(
    dag_id="hw3_shop",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["hw3"],
)
def hw3_shop():
    @task
    def staging():
        run_sql("staging.sql")

    @task
    def intermediate():
        run_sql("intermediate.sql")

    @task
    def facts():
        run_sql("facts.sql", get_current_context()["ds"])

    @task
    def dimensions():
        run_sql("dimensions.sql")

    @task
    def check():
        day = get_current_context()["ds"]
        problems = TrinoHook(trino_conn_id=CONN_ID).get_records(read_sql("check_day.sql", day))
        if problems:
            details = "; ".join(f"{issue}: {item}" for issue, item in problems)
            raise ValueError(f"Проверка за {day} не пройдена, нарушений {len(problems)}: {details}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
