-- =====================================================================
-- ВИТРИНЫ (звезда): mart.dim_date, dim_customer (SCD2), dim_item,
-- dim_branch, fact_sales.
-- Зерно факта: одна строка заказа (order_detail_id).
-- Обновление после каждой порции:
--   CALL rv.load_raw_vault(N);
--   CALL bv.refresh_business_vault();
--   CALL mart.refresh_mart();
-- =====================================================================

-- ---------------------------------------------------------------------
-- Вспомогательная функция: единый вид географических названий.
-- 'KIRSEHIR' / 'Kırsehir' / 'KIRŞEHIR' -> 'Kirsehir'
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION mart.clean_geo(v text)
RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT initcap(lower(translate(trim(v), 'İıŞşÜüÇçĞğÖö', 'IiSsUuCcGgOo')));
$$;

-- ---------------------------------------------------------------------
-- dim_date: генерируется один раз. Диапазон с запасом;
-- тест M03 проверит, что все даты фактов в него попали.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.dim_date (
    date_key     int PRIMARY KEY,           -- YYYYMMDD
    full_date    date NOT NULL UNIQUE,
    year         smallint NOT NULL,
    quarter      smallint NOT NULL,
    month        smallint NOT NULL,
    month_name   text NOT NULL,
    year_month   text NOT NULL,             -- 'YYYY-MM'
    iso_week     smallint NOT NULL,
    day_of_month smallint NOT NULL,
    day_of_week  smallint NOT NULL,         -- 1=Mon .. 7=Sun
    day_name     text NOT NULL,
    is_weekend   boolean NOT NULL
);

INSERT INTO mart.dim_date
SELECT to_char(d, 'YYYYMMDD')::int, d,
       extract(year    FROM d), extract(quarter FROM d), extract(month FROM d),
       to_char(d, 'FMMonth'), to_char(d, 'YYYY-MM'),
       extract(week    FROM d), extract(day FROM d), extract(isodow FROM d),
       to_char(d, 'FMDay'), extract(isodow FROM d) IN (6, 7)
FROM generate_series('2020-01-01'::date, '2025-12-31'::date, interval '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;

-- ---------------------------------------------------------------------
-- dim_branch (SCD1). Координаты из bv.branch_geo.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.dim_branch (
    branch_key   int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hk_branch    char(64) UNIQUE,
    branch_id    text NOT NULL,
    branch_town  text,
    region       text,
    city         text,
    lat          numeric(9,6),
    lon          numeric(9,6),
    coord_source text
);

INSERT INTO mart.dim_branch (branch_key, hk_branch, branch_id, branch_town, region, city, coord_source)
OVERRIDING SYSTEM VALUE
SELECT -1, NULL, 'UNKNOWN', 'Unknown', 'Unknown', 'Unknown', 'unknown'
WHERE NOT EXISTS (SELECT 1 FROM mart.dim_branch WHERE branch_key = -1);

CREATE OR REPLACE PROCEDURE mart.refresh_dim_branch()
LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    INSERT INTO mart.dim_branch
        (hk_branch, branch_id, branch_town, region, city, lat, lon, coord_source)
    SELECT g.hk_branch, g.branch_id,
           coalesce(mart.clean_geo(g.branch_town), 'Unknown'),
           coalesce(mart.clean_geo(g.region),      'Unknown'),
           coalesce(mart.clean_geo(g.city),        'Unknown'),
           g.lat, g.lon, g.coord_source
    FROM bv.branch_geo g
    ON CONFLICT (hk_branch) DO UPDATE
        SET branch_id = EXCLUDED.branch_id, branch_town = EXCLUDED.branch_town,
            region = EXCLUDED.region, city = EXCLUDED.city,
            lat = EXCLUDED.lat, lon = EXCLUDED.lon, coord_source = EXCLUDED.coord_source
        WHERE (dim_branch.branch_id, dim_branch.branch_town, dim_branch.region, dim_branch.city,
               dim_branch.lat, dim_branch.lon, dim_branch.coord_source)
              IS DISTINCT FROM
              (EXCLUDED.branch_id, EXCLUDED.branch_town, EXCLUDED.region, EXCLUDED.city,
               EXCLUDED.lat, EXCLUDED.lon, EXCLUDED.coord_source);
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'dim_branch: +/~%', n;
END;
$$;

-- ---------------------------------------------------------------------
-- dim_item (SCD1). Иерархия категорий развёрнута в 4 уровня, бренд.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.dim_item (
    item_key   int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hk_item    char(64) UNIQUE,
    item_id    text NOT NULL,
    item_code  text,
    item_name  text,
    brand      text,
    category1  text,
    category2  text,
    category3  text,
    category4  text
);

INSERT INTO mart.dim_item (item_key, hk_item, item_id, item_name, brand,
                           category1, category2, category3, category4)
OVERRIDING SYSTEM VALUE
SELECT -1, NULL, 'UNKNOWN', 'Unknown', 'Unknown', 'Unknown', 'Unknown', 'Unknown', 'Unknown'
WHERE NOT EXISTS (SELECT 1 FROM mart.dim_item WHERE item_key = -1);

CREATE OR REPLACE PROCEDURE mart.refresh_dim_item()
LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    INSERT INTO mart.dim_item
        (hk_item, item_id, item_code, item_name, brand,
         category1, category2, category3, category4)
    SELECT h.hk_item, h.itemid, s.itemcode, s.itemname, s.brand,
           s.category1, s.category2, s.category3, s.category4
    FROM rv.h_item h
    JOIN LATERAL (
        SELECT x.* FROM rv.s_item x
        WHERE x.hk_item = h.hk_item ORDER BY x.load_dts DESC LIMIT 1
    ) s ON true
    ON CONFLICT (hk_item) DO UPDATE
        SET item_code = EXCLUDED.item_code, item_name = EXCLUDED.item_name,
            brand = EXCLUDED.brand, category1 = EXCLUDED.category1,
            category2 = EXCLUDED.category2, category3 = EXCLUDED.category3,
            category4 = EXCLUDED.category4
        WHERE (dim_item.item_code, dim_item.item_name, dim_item.brand,
               dim_item.category1, dim_item.category2, dim_item.category3, dim_item.category4)
              IS DISTINCT FROM
              (EXCLUDED.item_code, EXCLUDED.item_name, EXCLUDED.brand,
               EXCLUDED.category1, EXCLUDED.category2, EXCLUDED.category3, EXCLUDED.category4);
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'dim_item: +/~%', n;
END;
$$;

-- ---------------------------------------------------------------------
-- dim_customer (SCD2) на основе PIT.
-- Версия = уникальная пара (версия профиля, версия адреса); valid_from =
-- первый снимок PIT, где пара появилась. Текущая версия: valid_to = 'infinity'.
-- Минимизация PII: email, ФИО и точный адрес в витрину не попадают.
-- Возраст не хранится (зависит от даты): считать в BI как
-- order_date - birth_year; поколение статично.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.dim_customer (
    customer_key     int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hk_customer      char(64),
    userid           text NOT NULL,
    valid_from       timestamptz NOT NULL,
    valid_to         timestamptz NOT NULL DEFAULT 'infinity',
    is_current       boolean NOT NULL DEFAULT true,
    gender           text,
    birth_year       int,
    generation       text,
    status           text,
    region           text,
    city             text,
    town             text,
    district         text,
    profile_load_dts timestamptz,
    address_load_dts timestamptz,
    UNIQUE (hk_customer, valid_from)
);
CREATE INDEX IF NOT EXISTS ix_dim_customer_current ON mart.dim_customer (userid) WHERE is_current;

INSERT INTO mart.dim_customer (customer_key, hk_customer, userid, valid_from, gender,
                               generation, region, city, town, district)
OVERRIDING SYSTEM VALUE
SELECT -1, NULL, 'UNKNOWN', '-infinity', 'U', 'Unknown', 'Unknown', 'Unknown', 'Unknown', 'Unknown'
WHERE NOT EXISTS (SELECT 1 FROM mart.dim_customer WHERE customer_key = -1);

CREATE OR REPLACE PROCEDURE mart.refresh_dim_customer()
LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    -- 1) новые версии
    INSERT INTO mart.dim_customer
        (hk_customer, userid, valid_from, gender, birth_year, generation, status,
         region, city, town, district, profile_load_dts, address_load_dts)
    SELECT v.hk_customer, h.userid, v.valid_from,
           coalesce(nullif(trim(sp.gender), ''), 'U'),
           extract(year FROM sp.birthdate)::int,
           CASE
               WHEN sp.birthdate IS NULL                       THEN 'Unknown'
               WHEN extract(year FROM sp.birthdate) <= 1945    THEN 'Silent'
               WHEN extract(year FROM sp.birthdate) <= 1964    THEN 'Boomers'
               WHEN extract(year FROM sp.birthdate) <= 1980    THEN 'Gen X'
               WHEN extract(year FROM sp.birthdate) <= 1996    THEN 'Millennials'
               ELSE 'Gen Z'
           END,
           sp.status,
           coalesce(mart.clean_geo(sa.region),   'Unknown'),
           coalesce(mart.clean_geo(sa.city),     'Unknown'),
           coalesce(mart.clean_geo(sa.town),     'Unknown'),
           coalesce(mart.clean_geo(sa.district), 'Unknown'),
           v.profile_load_dts, v.address_load_dts
    FROM (
        SELECT hk_customer, profile_load_dts, address_load_dts,
               min(snapshot_dts) AS valid_from
        FROM bv.pit_customer
        GROUP BY hk_customer, profile_load_dts, address_load_dts
    ) v
    JOIN rv.h_customer h ON h.hk_customer = v.hk_customer
    LEFT JOIN rv.s_customer_profile sp
           ON sp.hk_customer = v.hk_customer AND sp.load_dts = v.profile_load_dts
    LEFT JOIN rv.s_customer_address sa
           ON sa.hk_customer = v.hk_customer AND sa.load_dts = v.address_load_dts
    WHERE NOT EXISTS (
        SELECT 1 FROM mart.dim_customer d
        WHERE d.hk_customer = v.hk_customer AND d.valid_from = v.valid_from
    );
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'dim_customer new versions: +%', n;

    -- 2) закрыть интервалы: valid_to = valid_from следующей версии
    WITH nxt AS (
        SELECT customer_key,
               coalesce(lead(valid_from) OVER (PARTITION BY hk_customer ORDER BY valid_from),
                        'infinity'::timestamptz) AS new_to
        FROM mart.dim_customer
        WHERE hk_customer IS NOT NULL
    )
    UPDATE mart.dim_customer d
    SET valid_to = n.new_to,
        is_current = (n.new_to = 'infinity')
    FROM nxt n
    WHERE n.customer_key = d.customer_key
      AND (d.valid_to <> n.new_to OR d.is_current <> (n.new_to = 'infinity'));
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'dim_customer closed versions: ~%', n;
END;
$$;

-- ---------------------------------------------------------------------
-- fact_sales. Деньги: line_amount = TOTALPRICE (фактическая сумма строки).
-- TOTALBASKET в факт не кладём: он на уровне заказа и дал бы двойной счёт.
-- Версия клиента: действующая на момент загрузки строки (load_dts);
-- если клиент приехал позже факта, берём ближайшую версию.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.fact_sales (
    hk_l_order_item char(64) PRIMARY KEY,
    order_id        text NOT NULL,           -- degenerate dimension
    order_detail_id text NOT NULL,
    date_key        int  NOT NULL,
    customer_key    int  NOT NULL,
    item_key        int  NOT NULL,
    branch_key      int  NOT NULL,
    quantity        numeric,
    unit_price      numeric,
    list_amount     numeric,
    line_amount     numeric,
    price_ratio     numeric(10,4),
    load_dts        timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_fact_date     ON mart.fact_sales (date_key);
CREATE INDEX IF NOT EXISTS ix_fact_customer ON mart.fact_sales (customer_key);
CREATE INDEX IF NOT EXISTS ix_fact_item     ON mart.fact_sales (item_key);
CREATE INDEX IF NOT EXISTS ix_fact_branch   ON mart.fact_sales (branch_key);

CREATE OR REPLACE PROCEDURE mart.refresh_fact_sales()
LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    INSERT INTO mart.fact_sales
        (hk_l_order_item, order_id, order_detail_id, date_key,
         customer_key, item_key, branch_key,
         quantity, unit_price, list_amount, line_amount, price_ratio, load_dts)
    SELECT b.hk_l_order_item, ho.orderid, li.orderdetailid,
           to_char(b.order_date, 'YYYYMMDD')::int,
           coalesce(dc.customer_key, -1), coalesce(di.item_key, -1), coalesce(db.branch_key, -1),
           li.amount, li.unitprice, li.amount * li.unitprice, li.totalprice,
           round(li.totalprice / NULLIF(li.amount * li.unitprice, 0), 4),
           li.load_dts
    FROM bv.bridge_order_line b
    JOIN rv.l_order_item li ON li.hk_l_order_item = b.hk_l_order_item
    JOIN rv.h_order      ho ON ho.hk_order        = b.hk_order
    LEFT JOIN mart.dim_item   di ON di.hk_item   = b.hk_item
    LEFT JOIN mart.dim_branch db ON db.hk_branch = b.hk_branch
    LEFT JOIN LATERAL (
        SELECT d.customer_key
        FROM mart.dim_customer d
        WHERE d.hk_customer = b.hk_customer
        ORDER BY (d.valid_from > li.load_dts),
                 abs(extract(epoch FROM (d.valid_from - li.load_dts)))
        LIMIT 1
    ) dc ON true
    WHERE NOT EXISTS (
        SELECT 1 FROM mart.fact_sales f WHERE f.hk_l_order_item = b.hk_l_order_item
    );
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'fact_sales: +%', n;
END;
$$;

-- ---------------------------------------------------------------------
-- RFM в витрине: сегмент по ТЕКУЩЕЙ версии клиента
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.v_customer_rfm AS
SELECT d.customer_key, d.userid, d.gender, d.generation, d.region, d.city,
       r.recency_days, r.frequency, r.monetary,
       r.r_score, r.f_score, r.m_score, r.segment
FROM bv.customer_rfm r
JOIN mart.dim_customer d ON d.hk_customer = r.hk_customer AND d.is_current;

-- ---------------------------------------------------------------------
-- Обновление всей витрины
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE mart.refresh_mart()
LANGUAGE plpgsql AS $$
BEGIN
    CALL mart.refresh_dim_branch();
    CALL mart.refresh_dim_item();
    CALL mart.refresh_dim_customer();
    CALL mart.refresh_fact_sales();
END;
$$;
