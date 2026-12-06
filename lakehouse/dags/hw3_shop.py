# hw3_shop.py. Ежедневный пайплайн магазина: staging -> intermediate -> facts -> dimensions -> check.
# Каждая задача читает готовый SQL из /opt/hw3/sql и выполняет его в Trino через подключение trino_shop.

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")
CONN_ID = "trino_shop"


def read_sql(name, day=None):
    """Читает SQL-файл. Если передана дата, подставляет её вместо {{ ds }}."""
    sql = (SQL_DIR / name).read_text(encoding="utf-8")
    if day is not None:
        sql = sql.replace("{{ ds }}", day)
    return sql


def run_sql(name, day=None):
    """Выполняет все команды файла по порядку."""
    TrinoHook(trino_conn_id=CONN_ID).run(read_sql(name, day), split_statements=True)


@dag(
    dag_id="hw3_shop",
    # Каждый день в 00:00 UTC считаем закончившиеся сутки: запуск за 10 марта стартует 11 марта, ds = 2026-03-10.
    schedule="@daily",
    # Границы - первый и последний день заказов в raw (2026-03-01 и 2026-07-11). Это 133 суточных запуска.
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    # Догоняем историю: после снятия с паузы планировщик создаст запуски за все прошедшие дни.
    catchup=True,
    # Дни считаются строго по очереди: dim_customers учитывает все уже опубликованные дни.
    max_active_runs=1,
    # Повтор задачи при временном сбое, например если Trino не успел ответить.
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["hw3"],
)
def hw3_shop():
    @task
    def staging():
        # Представления над полным набором raw, дата не нужна.
        run_sql("staging.sql")

    @task
    def intermediate():
        # Показатели заказа, платежи и возвраты, позиции, иерархия категорий. Дата не нужна.
        run_sql("intermediate.sql")

    @task
    def facts():
        # Заказы и позиции только за день запуска.
        run_sql("facts.sql", get_current_context()["ds"])

    @task
    def dimensions():
        # Календарь и товары из полного набора, показатели клиентов по всем опубликованным заказам.
        run_sql("dimensions.sql")

    @task
    def check():
        # Каждая строка результата - нарушение. Пустой результат - успех.
        day = get_current_context()["ds"]
        problems = TrinoHook(trino_conn_id=CONN_ID).get_records(read_sql("check_day.sql", day))
        if problems:
            details = "; ".join(f"{issue}: {item}" for issue, item in problems)
            raise ValueError(f"Проверка за {day} не пройдена, нарушений {len(problems)}: {details}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
