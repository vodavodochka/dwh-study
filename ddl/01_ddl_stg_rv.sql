CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS rv;
CREATE SCHEMA IF NOT EXISTS bv;
CREATE SCHEMA IF NOT EXISTS mart;

-- ---------------------------------------------------------------------
-- Хеш-функции: единая нормализация для всех слоёв
-- trim + upper, NULL -> '', разделитель '||'
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION rv.hash_key(VARIADIC parts text[])
RETURNS char(64)
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT encode(
        sha256(convert_to(
            array_to_string(
                ARRAY(SELECT upper(trim(coalesce(p, ''))) FROM unnest(parts) AS p),
                '||'),
            'UTF8')),
        'hex')::char(64);
$$;

-- hash_diff: то же самое, но для набора атрибутов саттелита
CREATE OR REPLACE FUNCTION rv.hash_diff(VARIADIC attrs text[])
RETURNS char(64)
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT rv.hash_key(VARIADIC attrs);
$$;

-- Парсинг десятичной запятой: '12,5' -> 12.5
CREATE OR REPLACE FUNCTION rv.to_num(v text)
RETURNS numeric
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT NULLIF(replace(trim(v), ',', '.'), '')::numeric;
$$;

-- ---------------------------------------------------------------------
-- STAGING: всё в text, плюс служебные поля
-- batch_id нужен, чтобы симулировать поток данных порциями
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS stg.customers (
    userid text, username_ text, namesurname text, status_ text,
    usergender text, userbirthdate text, region text, city text,
    town text, district text, addresstext text,
    load_dts timestamptz NOT NULL DEFAULT now(),
    record_source text NOT NULL DEFAULT 'Customers.csv',
    batch_id bigint
);

CREATE TABLE IF NOT EXISTS stg.orders (
    orderid text, branch_id text, date_ text, userid text,
    namesurname text, totalbasket text,
    load_dts timestamptz NOT NULL DEFAULT now(),
    record_source text NOT NULL DEFAULT 'Orders.csv',
    batch_id bigint
);

CREATE TABLE IF NOT EXISTS stg.order_details (
    orderid text, orderdetailid text, amount text, unitprice text,
    totalprice text, itemid text, itemcode text,
    load_dts timestamptz NOT NULL DEFAULT now(),
    record_source text NOT NULL DEFAULT 'Order_Details.csv',
    batch_id bigint
);

CREATE TABLE IF NOT EXISTS stg.categories (
    itemid text, category1 text, category1_id text, category2 text,
    category2_id text, category3 text, category3_id text,
    category4 text, category4_id text, brand text, itemcode text,
    itemname text,
    load_dts timestamptz NOT NULL DEFAULT now(),
    record_source text NOT NULL DEFAULT 'Categories.csv',
    batch_id bigint
);

CREATE TABLE IF NOT EXISTS stg.branches (
    branch_id text, region text, city text, town text,
    branch_town text, lat text, lon text,
    load_dts timestamptz NOT NULL DEFAULT now(),
    record_source text NOT NULL DEFAULT 'Branches.csv',
    batch_id bigint
);

-- ---------------------------------------------------------------------
-- RAW VAULT: хабы
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rv.h_customer (
    hk_customer   char(64) PRIMARY KEY,
    userid        text NOT NULL UNIQUE,
    load_dts      timestamptz NOT NULL,
    record_source text NOT NULL
);

CREATE TABLE IF NOT EXISTS rv.h_order (
    hk_order      char(64) PRIMARY KEY,
    orderid       text NOT NULL UNIQUE,
    load_dts      timestamptz NOT NULL,
    record_source text NOT NULL
);

CREATE TABLE IF NOT EXISTS rv.h_item (
    hk_item       char(64) PRIMARY KEY,
    itemid        text NOT NULL UNIQUE,
    load_dts      timestamptz NOT NULL,
    record_source text NOT NULL
);

CREATE TABLE IF NOT EXISTS rv.h_branch (
    hk_branch     char(64) PRIMARY KEY,
    branch_id     text NOT NULL UNIQUE,
    load_dts      timestamptz NOT NULL,
    record_source text NOT NULL
);

-- ---------------------------------------------------------------------
-- RAW VAULT: линки
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rv.l_order_customer (
    hk_l_order_customer char(64) PRIMARY KEY,
    hk_order    char(64) NOT NULL REFERENCES rv.h_order,
    hk_customer char(64) NOT NULL REFERENCES rv.h_customer,
    load_dts      timestamptz NOT NULL,
    record_source text NOT NULL
);

CREATE TABLE IF NOT EXISTS rv.l_order_branch (
    hk_l_order_branch char(64) PRIMARY KEY,
    hk_order  char(64) NOT NULL REFERENCES rv.h_order,
    hk_branch char(64) NOT NULL REFERENCES rv.h_branch,
    load_dts      timestamptz NOT NULL,
    record_source text NOT NULL
);

-- Non-historized link: строка заказа не меняется, атрибуты лежат в линке.
-- orderdetailid входит в ключ (dependent child key).
CREATE TABLE IF NOT EXISTS rv.l_order_item (
    hk_l_order_item char(64) PRIMARY KEY,
    hk_order  char(64) NOT NULL REFERENCES rv.h_order,
    hk_item   char(64) NOT NULL REFERENCES rv.h_item,
    orderdetailid text NOT NULL,
    amount     numeric,
    unitprice  numeric,
    totalprice numeric,
    load_dts      timestamptz NOT NULL,
    record_source text NOT NULL
);

-- ---------------------------------------------------------------------
-- RAW VAULT: саттелиты (PK = hash_key + load_dts)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rv.s_customer_profile (
    hk_customer char(64) NOT NULL REFERENCES rv.h_customer,
    load_dts    timestamptz NOT NULL,
    hash_diff   char(64) NOT NULL,
    record_source text NOT NULL,
    username    text,
    namesurname text,
    status      text,
    gender      text,
    birthdate   date,
    PRIMARY KEY (hk_customer, load_dts)
);

CREATE TABLE IF NOT EXISTS rv.s_customer_address (
    hk_customer char(64) NOT NULL REFERENCES rv.h_customer,
    load_dts    timestamptz NOT NULL,
    hash_diff   char(64) NOT NULL,
    record_source text NOT NULL,
    region      text,
    city        text,
    town        text,
    district    text,
    addresstext text,
    PRIMARY KEY (hk_customer, load_dts)
);

CREATE TABLE IF NOT EXISTS rv.s_order (
    hk_order  char(64) NOT NULL REFERENCES rv.h_order,
    load_dts  timestamptz NOT NULL,
    hash_diff char(64) NOT NULL,
    record_source text NOT NULL,
    order_date  timestamp,
    totalbasket numeric(14,2),
    PRIMARY KEY (hk_order, load_dts)
);

-- Иерархия категорий и бренд плоско в саттелите (решение: без H_CATEGORY)
CREATE TABLE IF NOT EXISTS rv.s_item (
    hk_item   char(64) NOT NULL REFERENCES rv.h_item,
    load_dts  timestamptz NOT NULL,
    hash_diff char(64) NOT NULL,
    record_source text NOT NULL,
    itemcode text, itemname text, brand text,
    category1 text, category1_id text,
    category2 text, category2_id text,
    category3 text, category3_id text,
    category4 text, category4_id text,
    PRIMARY KEY (hk_item, load_dts)
);

-- Референс «город -> филиал» (Branches.csv: одна строка на TOWN).
-- LAT/LON здесь принадлежат TOWN, а не филиалу. Сырые значения, без деления.
CREATE TABLE IF NOT EXISTS rv.r_town_branch (
    town        text PRIMARY KEY,
    branch_id   text NOT NULL,
    region      text,
    city        text,
    branch_town text,
    lat_raw     text,
    lon_raw     text,
    load_dts      timestamptz NOT NULL,
    record_source text NOT NULL
);

-- S_BRANCH: атрибуты, одинаковые для всего branch_id.
-- Состав колонок уточним после профилирования (см. проверки по Branches).
CREATE TABLE IF NOT EXISTS rv.s_branch (
    hk_branch char(64) NOT NULL REFERENCES rv.h_branch,
    load_dts  timestamptz NOT NULL,
    hash_diff char(64) NOT NULL,
    record_source text NOT NULL,
    branch_town text,
    PRIMARY KEY (hk_branch, load_dts)
);

-- Индексы под джойны по линкам
CREATE INDEX IF NOT EXISTS ix_loc_order    ON rv.l_order_customer (hk_order);
CREATE INDEX IF NOT EXISTS ix_loc_customer ON rv.l_order_customer (hk_customer);
CREATE INDEX IF NOT EXISTS ix_lob_order    ON rv.l_order_branch (hk_order);
CREATE INDEX IF NOT EXISTS ix_lob_branch   ON rv.l_order_branch (hk_branch);
CREATE INDEX IF NOT EXISTS ix_loi_order    ON rv.l_order_item (hk_order);
CREATE INDEX IF NOT EXISTS ix_loi_item     ON rv.l_order_item (hk_item);
CREATE INDEX IF NOT EXISTS ix_stg_customers_batch     ON stg.customers (batch_id);
CREATE INDEX IF NOT EXISTS ix_stg_orders_batch        ON stg.orders (batch_id);
CREATE INDEX IF NOT EXISTS ix_stg_order_details_batch ON stg.order_details (batch_id);