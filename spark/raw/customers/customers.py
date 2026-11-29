import os

from pyspark.sql import SparkSession


PG = dict(
    host='postgres',
    port=5432,
    dbname=os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
)

BUCKET = 'de-course'
CUSTOMERS_PATH = f"s3a://{BUCKET}/raw/customers"

spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)

jdbc = dict(
    url=f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}",
    user=PG['user'],
    password=PG['password'],
    driver='org.postgresql.Driver',
)

# Задача 1.1. Полный снимок справочника клиентов
# where не нужен,т.к. клиентов мало (40 строк), поэтому каждый раз читаем таблицу полностью.
# Правило "данные меняются до 3 дней" здесь не применяется, потому что оно нужно, чтобы не перечитывать
# всю историю, а справочник мы и так перечитываем полностью. Любое изменение клиента,
# даже давнее, попадёт в снимок при следующем запуске.
query = """
    SELECT customer_id
         , registered_at
         , city
         , acquisition_channel
    FROM public.customers
"""

df_customers = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Запись без partitionBy: у снимка нет окна по датам, следовательно должна перезаписывается вся таблица целиком.
# mode("overwrite") делает загрузку идемпотентной:, тоесть сколько раз ни запускай, в приёмнике
# будет ровно один актуальный снимок, без дубликатов.
# Проверка sink_has_data не нужна, она выбирает между полной загрузкой и инкрементом,
# а здесь загрузка всегда полная, независимо от того, есть ли данные в приёмнике.
(
    df_customers.write
    .format("parquet")
    .mode("overwrite")
    .save(CUSTOMERS_PATH)
)

print(f"Сохранено: {CUSTOMERS_PATH}, строк: {df_customers.count()}")
