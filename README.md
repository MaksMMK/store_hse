# store_hse

Домашнее задание 1: витрины интернет-магазина в Greenplum.

Loader копирует таблицы магазина в схему `raw`, а dbt собирает из них витрины
по схеме «звезда» в схеме `analytics_marts`.

## Запуск

```bash
docker compose down -v && docker compose up -d   # чистые базы и загрузка raw
docker compose logs loader                       # дождаться строки «Готово»
docker compose run --rm dbt build                # должно быть ERROR=0 и один WARN (заказ 113)
```

Документация проекта:

```bash
docker compose run --rm dbt docs generate
docker compose run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8080 --no-browser
```

## Модель данных

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_id"
    dim_customers ||--o{ fct_order_items : "customer_id"
    dim_dates ||--o{ fct_orders : "order_date = date_day"
    dim_dates ||--o{ fct_order_items : "order_date = date_day"
    dim_products ||--o{ fct_order_items : "product_id"
    fct_orders ||--|{ fct_order_items : "order_id"

    fct_orders {
        int order_id PK
        int customer_id FK
        date order_date FK
        text order_status
        numeric order_amount
        int items_count
        numeric paid_amount
        numeric refunded_amount
        numeric net_paid_amount
        boolean is_confirmed
    }
    fct_order_items {
        text order_item_id PK
        int order_id FK
        int product_id FK
        int customer_id FK
        date order_date FK
        text order_status
        int quantity
        numeric unit_price
        numeric discount_amount
        numeric line_amount
        boolean is_confirmed
    }
    dim_customers {
        int customer_id PK
        text city
        text acquisition_channel
        int first_confirmed_order_id
        timestamp first_confirmed_at
        int confirmed_orders_count
        numeric confirmed_revenue
        boolean is_buyer
    }
    dim_products {
        int product_id PK
        text product_name
        text brand
        text category_name
        text parent_category_name
        text root_category_name
    }
    dim_dates {
        date date_day PK
        int year_number
        int quarter_number
        int month_number
        int day_of_week
        boolean is_weekend
    }
```

| Витрина | Зернистость | На какой вопрос отвечает |
| --- | --- | --- |
| `fct_orders` | один заказ | Сколько заказов и денег, что оплатили и вернули |
| `fct_order_items` | один товар в заказе | Что именно покупали: выручка по категориям и брендам |
| `dim_customers` | один клиент, даже если ничего не купил | Кто покупает: город, канал, первая покупка |
| `dim_products` | один товар | Какой бренд у товара и в какой он категории |
| `dim_dates` | один день | Чтобы считать по месяцам, кварталам и выходным |

### Граф зависимостей

![Граф lineage из dbt docs](docs/lineage.png)

## Хранение в Greenplum

| Витрина | Распределение | Хранение | Почему |
| --- | --- | --- | --- |
| `fct_orders` | `order_id` | heap | Значения уникальные, строки ложатся ровно. Так же распределены сырые заказы, позиции и платежи |
| `fct_order_items` | `order_id` | колоночное | JOIN с `fct_orders` идёт локально. Отчёты обычно читают только несколько колонок |
| `dim_customers` | `replicated` | heap | Таблица маленькая, JOIN идёт без пересылки. Если клиентов станет очень много, лучше `distributed by (customer_id)` |
| `dim_products` | `replicated` | heap | Маленький справочник, JOIN идёт без пересылки |
| `dim_dates` | `replicated` | heap | Мало строк, нужен почти в каждом отчёте |

Оба факта распределены по `order_id`, поэтому строки одного заказа лежат на одном сегменте и JOIN
идёт без пересылки. Если распределить `fct_order_items` по `product_id`, для JOIN строки придётся
пересылать по сети (Redistribute Motion). Плюс товаров всего 13 и продаются они неравномерно,
так что будет перекос.

`order_status` тоже плохой ключ: у него 4 значения, и большинство заказов имеют статус `paid`.

Проверка:

```sql
select c.relname, pg_get_table_distributedby(c.oid) as distribution, am.amname as storage
from pg_class c
join pg_namespace n on n.oid = c.relnamespace
left join pg_am am on am.oid = c.relam
where n.nspname = 'analytics_marts' and c.relkind = 'r';
```

### Замеры

Сделал копию `fct_order_items` с `distributed by (product_id)` и сравнил.

Строк на сегментах (0, 1, 2, 3):

| Таблица | Сегмент 0 | Сегмент 1 | Сегмент 2 | Сегмент 3 |
| --- | --- | --- | --- | --- |
| `fct_orders`, `order_id` | 30 | 32 | 34 | 39 |
| `fct_order_items`, `order_id` | 87 | 113 | 98 | 127 |
| Копия, `product_id` | 86 | 76 | 185 | 78 |

При `product_id` на одном сегменте оказалось 185 строк, это перекос.

В `EXPLAIN` для JOIN с `fct_orders` при `order_id` под `Hash Join` нет Motion, соединение идёт на месте.
При `product_id` перед соединением появляется `Redistribute Motion` по `order_id`.
Оценка стоимости почти не отличается (862.05 и 862.06), потому что данных мало.
Опытную таблицу после этого удалил.

## Инкрементальная модель fct_order_items

Из двух вариантов дополнительного задания я выбрал инкрементальную модель (`unique_key='order_item_id'`).
`dbt_utils` не подошёл: проверочная команда не запускает `dbt deps`, а `dbt_packages/` не лежит в репозитории.

Первый запуск строит таблицу целиком. Дальше dbt заменяет только заказы за последние 3 дня от самой
свежей даты в витрине: свежий заказ ещё могут оплатить или отменить.

Что модель пропустит:

- заказ старше 3 дней вернули или оплатили: в витрине останутся старые `order_status` и `is_confirmed`,
  а `fct_orders` покажет новые значения;
- изменили старую позицию: останутся старые количество, цена или скидка;
- строку удалили в источнике: в витрине она останется;
- старый заказ задним числом стал тестовым: из витрины он не исчезнет;
- заказ загрузили с опозданием, и его дата вне окна: в витрину он не попадёт.

Расхождение `is_confirmed` с `fct_orders` ловит тест `assert_order_items_confirmation_is_fresh`.
Исправляется полной пересборкой: `dbt run --full-refresh -s fct_order_items`.

### Проверил на практике

Поменял в `raw.orders` статус старого заказа 101 с `paid` на `returned` и запустил
`dbt run -s fct_orders fct_order_items`.

- `fct_orders` собралась целиком - `SELECT 135`, новый статус виден.
- `fct_order_items` заменила только 9 последних строк - `INSERT 0 9`, заказ 101 не затронут.
- Тест `assert_order_items_confirmation_is_fresh` упал - `FAIL 1`, позиция заказа устарела.

После `dbt run --full-refresh -s fct_order_items` тест снова прошёл.
Потом вернул данные через `docker compose run --rm loader` и пересобрал проект.

## Результат проверки

`dbt build` на чистых базах: `PASS=126 WARN=1 ERROR=0 SKIP=0 TOTAL=127`.
Единственный WARN - заказ 113 с двойным списанием.

Цифры из самопроверки, посчитанные запросами к витринам:

| Проверка | Ожидается | Получилось |
| --- | --- | --- |
| Строк в `fct_orders` | 135 | 135 |
| Подтверждённые заказы | 106 | 106 |
| Сумма подтверждённых заказов | 91 620,00 | 91 620,00 |
| Строк в `fct_order_items` | 425 | 425 |
| Сумма `line_amount` по подтверждённым | 91 620,00 | 91 620,00 |
| `dim_customers`: всего / покупателей | 40 / 29 | 40 / 29 |
| Клиент 1: первый заказ / покупок / сумма | 101 / 9 / 7 280,00 | 101 / 9 / 7 280,00 |
| Клиент 40: покупатель | нет | нет |
| Строк в `dim_products` | 13 | 13 |
| Выручка Electronics | 59 994,28 | 59 994,28 |
| Выручка Home | 31 625,72 | 31 625,72 |
| `dim_dates`: дней и диапазон | 133, 2026-03-01 - 2026-07-11 | 133, 2026-03-01 - 2026-07-11 |

## Как шла работа

Docker сначала не поставился: не хватало Virtual Machine Platform, пришлось запускать `wsl --install`.
Скриншот графа не попал в первый коммит, потому что в папке `docs` его не было, добавил отдельно.
Один раз SQL-запрос вставил в PowerShell вместо DBeaver и получил ошибку.

Самое полезное - замеры. При `product_id` на одном сегменте оказалось 185 строк, а опыт с заказом 101
показал, что инкрементальная модель правда пропускает старые изменения.

## Тесты

Generic-тесты: `unique`, `not_null`, `relationships`, `accepted_values` и свой `non_negative` из `tests/generic/`.

Singular-тесты:

| Тест | Что проверяет |
| --- | --- |
| `assert_order_amount_matches_items` | Сумма заказа равна сумме его позиций |
| `assert_confirmed_revenue_matches_source` | Подтверждённые покупки в витрине совпадают с расчётом по сырым таблицам |
| `assert_returned_orders_fully_refunded` | По возвращённому заказу `net_paid_amount = 0` |
| `assert_confirmed_orders_not_overcharged` | С подтверждённого заказа не списали больше его суммы (WARN) |
| `assert_first_purchase_after_registration` | Первая покупка не раньше регистрации |
| `assert_first_purchase_is_earliest` | `first_confirmed_order_id` указывает на самую раннюю покупку клиента |
| `assert_order_items_confirmation_is_fresh` | `is_confirmed` в позициях совпадает с заказом |
| `assert_refunds_only_for_returned_orders` | Возврат есть только у заказа со статусом `returned` |

### Что нашёл тест на переплату

`assert_confirmed_orders_not_overcharged` даёт WARN на заказ 113: сумма 200, но прошло два успешных
платежа по 200 с разницей в минуту, то есть списали 400. Возврата лишних 200 в данных нет.

Данные я не менял: ошибка в источнике, и исправлять её надо там. На выручку это не влияет, потому что
она считается по `order_amount`. Поэтому тест стоит с `severity: warn`.
# Домашнее задание 2: 
Spark

Пайплайн raw => staging => intermediate => marts на PySpark. Данные читаются из PostgreSQL (база "shop" )
и записываются в хранилище MinIO (бакет "de-course") в формате parquet

| Слой         | Таблицы                                                      | Как грузится |
| ---          | ---                                                          | ---                             |
| raw          | `customers`, `products`, `product_categories`, `order_items` | Полный снимок, перезапись целиком |
| raw          | `orders`, `payments`, `events`                               | Инкремент за окно [LOAD_DATE - 3 дня; LOAD_DATE), партиции по дате |
| staging      | `stg_orders`, `stg_payments`                                 | Окно по партициям, pending-платежи всегда |
| intermediate | `int_orders_with_payments`                                   | Платежи свёрнуты до заказа, затем left join |
| marts        | `fct_orders`                                                 | Без тестовых заказов |

Все записи идемпотентны: `mode("overwrite")` + `partitionBy` при `partitionOverwriteMode = dynamic`,
поэтому повторный запуск с той же датой перезаписывает только партиции окна и не создаёт дубликатов

Запуск всех проверок за 2026-03-05 и 2026-03-06:

    docker exec ubuntu-vm bash -c 'bash /home/student/study/store_hse/spark_check/runner.sh'

Результат: `RUNNER FINISHED: все прогоны (2026-03-05 2026-03-06) успешно завершены`, 22 проверки PASSED.
За 2026-03-05 в fct_orders 5 заказов окна, за 2026-03-06 - 6.

Что пришлось изменить и поправить:

- `runner.sh` вызывал `docker exec`, а внутри `ubuntu-vm` докера нет - теперь скрипт работает и там, и с компьютера.
- Лог переименован в `checks.log`, как в задании, и добавлен в `.gitignore`
- `.gitattributes` закрепляет переводы строк LF для `.sh` и `.py`: на Windows Git менял их на CRLF, и в Linux-контейнере скрипты бы не запустились
- Во время работы на диске кончилось место, Docker падал, а запись `int_orders_with_payments` оборвалась
  (проверка показала 3 строки вместо 5). После очистки диска перезапустил скрипт, проверка прошла
## Домашнее задание 3: Airflow + Trino + Iceberg

Всё лежит в папке `lakehouse/`. Стенд, SQL слоёв, `report.py` и `report.sql` взяты из задания без изменений. Моя часть — `sql/ddl.sql` и `dags/hw3_shop.py`, плюс два отчёта.

### Что сделано

**`sql/ddl.sql`** — схема `iceberg.marts` и пять таблиц: `fct_orders`, `fct_order_items`, `dim_customers`, `dim_products`, `dim_dates`. `fct_orders` взята из примера в задании, остальные составлял по тому, какие колонки заполняют `facts.sql` и `dimensions.sql`:
- id — `integer`, как в raw; `order_item_id` — `varchar`, потому что это строка вида `<order_id>-<product_id>`;
- моменты времени — `timestamp(6)`, календарные дни — `date`;
- деньги — `decimal(12, 2)`, как в источнике. Исключения: `line_amount` = `quantity * unit_price - discount_amount`, Trino выводит для этого выражения `decimal(23, 2)`, его и взял, чтобы MERGE не обрезал значение; `confirmed_revenue` — `decimal(18, 2)`, так его приводит `dimensions.sql`;
- счётчики (`count(*)`) и `year/quarter/month/day_of_week` — `bigint`, потому что Trino возвращает именно его;
- факты партиционированы по `order_date`.

Скрипт можно запускать повторно (`if not exists`). Запускал так:

```powershell
Get-Content sql\ddl.sql -Raw | docker compose exec -T trino trino
```

**`dags/hw3_shop.py`** — DAG `hw3_shop` на TaskFlow API. Пять задач по порядку: `staging >> intermediate >> facts >> dimensions >> check`. Каждая читает свой файл из `/opt/hw3/sql` и выполняет его в Trino через подключение `trino_shop` (`split_statements=True`). В `facts` и `check` вместо `{{ ds }}` подставляется дата запуска.

Настройки:
- `schedule="@daily"`, `start_date` 2026-03-01, `end_date` 2026-07-11 (UTC) — первый и последний день заказов в raw, получается 133 запуска;
- `catchup=True` — после снятия с паузы Airflow сам догоняет всю историю;
- `max_active_runs=1` — дни идут строго по одному, потому что `dim_customers` считается по всем уже опубликованным дням;
- `retries=2` с паузой в минуту — на случай, если Trino не успел ответить;
- `check` берёт строки из `check_day.sql` через `get_records()` и, если они есть, падает с датой и списком нарушений.

Подключение `trino_shop` создано в Airflow (Admin → Connections): тип Trino, host `trino`, port `8080` (внутренний порт контейнера, а не 8195), login `student`, schema `raw`, extra `{"catalog": "iceberg", "timezone": "UTC"}`.

### Результат

Все 133 запуска завершились успешно. Первый отчёт (`report_2026-12-07_10-29-55_801187.tsv`), снят после прогона всей истории:

| Показатель | Получилось | Ожидается |
|---|---:|---:|
| Дней совпало с raw | 133 из 133 | 133 |
| Заказы | 135 | 135 |
| Подтверждённые заказы | 106 | 106 |
| Подтверждённая выручка | 91 620.00 | 91 620.00 |
| Позиции | 425 | 425 |
| Клиенты | 40 | 40 |
| Товары | 13 | 13 |
| Дни календаря | 133 | 133 |

### Повторный расчёт 6 марта

В Grid выбрал запуск за 2026-03-06, задачу `staging` → Clear с Downstream (Past и Future выключены). Перезапустились все пять задач, у каждой стало две попытки, обе success. Второй отчёт (`report_2026-12-07_10-52-17_802625.tsv`) полностью совпал с первым: `report.py` написал «Отчёт совпадает с предыдущим». То есть повторный расчёт дня ничего не задвоил и не потерял: MERGE по ключу обновляет те же строки, а Iceberg публикует новую версию таблицы целиком.

### Что было по ходу

- Первый `docker compose up --build` упал на сборке MinIO: при скачивании Go-библиотек обрывалось соединение (`EOF`). Повторный `docker compose build s3` прошёл, скачанное уже лежало в кэше. Временно добавлял в `Dockerfile.minio` зеркало `GOPROXY`, но оно не понадобилось, и файл вернул как в задании.
- Проверял витрину запросами в DBeaver через Trino (`localhost:8195`, каталог `iceberg`). Чуть не перепутал метрику: подтверждённая выручка в задании — это сумма `order_amount`, а не `net_paid_amount` (по второй у меня сначала вышло 91 820).
