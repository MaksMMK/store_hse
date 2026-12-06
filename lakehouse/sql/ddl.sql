-- Пять таблиц витрин в Iceberg. Скрипт можно запускать повторно: if not exists ничего не пересоздаёт.
-- Типы взяты из raw (show columns from iceberg.raw.<таблица>) и из того, что считают facts.sql и dimensions.sql.

create schema if not exists iceberg.marts;

-- Заказ без тестовых. Пример из задания.
create table if not exists iceberg.marts.fct_orders (
    order_id integer,
    customer_id integer,
    order_date date,
    ordered_at timestamp(6),
    order_status varchar,
    order_amount decimal(12, 2),
    paid_amount decimal(12, 2),
    refunded_amount decimal(12, 2),
    net_paid_amount decimal(12, 2),
    successful_payments_count bigint,
    first_paid_at timestamp(6),
    is_confirmed boolean,
    items_count bigint
)
with (partitioning = array['order_date']);

-- Товар в заказе. order_item_id = '<order_id>-<product_id>', поэтому varchar.
-- line_amount = quantity * unit_price - discount_amount: integer * decimal(12, 2) даёт decimal(22, 2),
-- после вычитания decimal(12, 2) получается decimal(23, 2). Берём ровно этот тип, чтобы сумма не обрезалась.
create table if not exists iceberg.marts.fct_order_items (
    order_item_id varchar,
    order_id integer,
    product_id integer,
    customer_id integer,
    order_date date,
    quantity integer,
    unit_price decimal(12, 2),
    discount_amount decimal(12, 2),
    line_amount decimal(23, 2),
    is_confirmed boolean
)
with (partitioning = array['order_date']);

-- Клиент, включая тех, кто ничего не купил.
-- registered_at и first_confirmed_at - моменты времени, поэтому timestamp(6), а не date.
-- count(*) в Trino возвращает bigint, выручку dimensions.sql приводит к decimal(18, 2).
create table if not exists iceberg.marts.dim_customers (
    customer_id integer,
    registered_at timestamp(6),
    city varchar,
    acquisition_channel varchar,
    first_confirmed_order_id integer,
    first_confirmed_at timestamp(6),
    confirmed_orders_count bigint,
    confirmed_revenue decimal(18, 2),
    is_buyer boolean
);

-- Товар с цепочкой категорий.
create table if not exists iceberg.marts.dim_products (
    product_id integer,
    product_name varchar,
    brand varchar,
    category_name varchar,
    parent_category_name varchar,
    root_category_name varchar
);

-- Календарь: календарная дата - date. year(), quarter(), month(), day_of_week() в Trino возвращают bigint.
create table if not exists iceberg.marts.dim_dates (
    order_date date,
    year bigint,
    quarter bigint,
    month bigint,
    day_of_week bigint,
    is_weekend boolean
);
