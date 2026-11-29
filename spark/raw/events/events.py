import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql import SparkSession


PG = dict(
    host='postgres',
    port=5432,
    dbname=os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
)

BUCKET = 'de-course'
EVENTS_PATH = f"s3a://{BUCKET}/raw/events"


def sink_has_data(spark: SparkSession, path: str) -> bool:
    """True, если в приёмнике уже есть данные."""
    try:
        return spark.read.parquet(path).limit(1).count() > 0
    except Exception:
        return False


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # перезапись только затронутых партиций
    .getOrCreate()
)

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

jdbc = dict(
    url=f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}",
    user=PG['user'],
    password=PG['password'],
    driver='org.postgresql.Driver',
)

# Задача 1.4. Инкремент по дате события, как в raw/orders:
# приёмник пуст - грузим всю таблицу, иначе только окно [LOAD_DATE - 3 дня; LOAD_DATE).
if sink_has_data(spark, EVENTS_PATH):
    print(f"Приёмник не пуст — инкремент [{start_date} .. {load_date})")
    where = f"""
        WHERE event_time >= '{start_date}'::timestamp
          AND event_time <  '{load_date}'::timestamp
    """
else:
    print("Данных в приёмнике нет — полная загрузка таблицы")
    where = ""

# Фильтр выполняется на стороне PostgreSQL: по сети идут только строки окна
query = f"""
    SELECT event_id
         , customer_id
         , event_time
         , event_type
         , product_id
         , session_id
    FROM public.events
    {where}
"""

df_events = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Партиция event_dt = дата события. event_time NOT NULL в источнике,
# поэтому папки __HIVE_DEFAULT_PARTITION__ здесь не будет (в отличие от payments).
df_events = df_events.withColumn("event_dt", F.to_date("event_time"))

# dynamic overwrite: перезаписываются только папки дат из окна, остальные не трогаются
(
    df_events.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("event_dt")
    .save(EVENTS_PATH)
)

print(f"Сохранено: {EVENTS_PATH}")
