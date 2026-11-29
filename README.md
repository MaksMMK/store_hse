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