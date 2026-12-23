-- =====================================================================
-- BUSINESS VAULT
--   1. bv.branch_geo       : координаты филиала (view)
--   2. bv.pit_customer     : Point-in-Time для клиента (профиль + адрес)
--   3. bv.bridge_order_line: мост заказ -> клиент -> филиал -> товар
--   4. bv.v_order_line     : расчётные поля строки заказа (view)
--   5. bv.customer_rfm     : RFM-сегменты (materialized view)
--   6. bv.refresh_business_vault() : обновление всего слоя
-- Запуск после каждой порции Raw Vault:
--   CALL bv.refresh_business_vault();
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. Координаты филиалов
-- LAT/LON в источнике без десятичной точки: 4197583330 -> 41.97583330 (/1e8).
-- Координаты в r_town_branch принадлежат ГОРОДУ, поэтому берём город филиала:
--   приоритет 1: town = branch_town
--   приоритет 2: town = branch_town || ' MERKEZ'
--   запасной:    центроид городов филиала
-- coord_source фиксирует, каким способом получены координаты.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW bv.branch_geo AS
WITH t AS (
    SELECT branch_id, town, branch_town, region, city,
           rv.to_num(lat_raw) / 1e8 AS lat,
           rv.to_num(lon_raw) / 1e8 AS lon,
           CASE
               WHEN upper(trim(town)) = upper(trim(branch_town))               THEN 1
               WHEN upper(trim(town)) = upper(trim(branch_town)) || ' MERKEZ'  THEN 2
           END AS prio
    FROM rv.r_town_branch
),
pick AS (
    SELECT DISTINCT ON (branch_id)
           branch_id, region, city, branch_town, lat, lon,
           CASE prio WHEN 1 THEN 'branch_town' ELSE 'branch_town_merkez' END AS coord_source
    FROM t
    WHERE prio IS NOT NULL
    ORDER BY branch_id, prio
),
centroid AS (
    SELECT branch_id,
           min(region) AS region, min(city) AS city, min(branch_town) AS branch_town,
           avg(lat) AS lat, avg(lon) AS lon
    FROM t
    GROUP BY branch_id
),
-- Медиана координат городов провинции: устойчива к единичным ошибкам источника
-- (у неоднозначных названий вроде Yenisehir координаты могут принадлежать другой провинции).
city_med AS (
    SELECT city,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY lat) AS lat,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY lon) AS lon
    FROM t
    WHERE lat IS NOT NULL AND lon IS NOT NULL
    GROUP BY city
),
cand AS (
    SELECT h.hk_branch, h.branch_id,
           coalesce(p.region,      c.region)      AS region,
           coalesce(p.city,        c.city)        AS city,
           coalesce(p.branch_town, c.branch_town) AS branch_town,
           coalesce(p.lat, c.lat)                 AS lat,
           coalesce(p.lon, c.lon)                 AS lon,
           CASE WHEN p.branch_id IS NOT NULL THEN p.coord_source
                WHEN c.branch_id IS NOT NULL THEN 'centroid'
                ELSE 'unknown' END                AS coord_source
    FROM rv.h_branch h
    LEFT JOIN pick     p ON p.branch_id = h.branch_id
    LEFT JOIN centroid c ON c.branch_id = h.branch_id
)
-- Точка дальше 1.5 градуса (~150 км) от медианы своей провинции считается ошибкой
-- источника и заменяется медианой; coord_source = 'city_median_fix'.
SELECT k.hk_branch, k.branch_id, k.region, k.city, k.branch_town,
       round((CASE WHEN o.is_outlier THEN m.lat ELSE k.lat END)::numeric, 6) AS lat,
       round((CASE WHEN o.is_outlier THEN m.lon ELSE k.lon END)::numeric, 6) AS lon,
       CASE WHEN o.is_outlier THEN 'city_median_fix' ELSE k.coord_source END AS coord_source
FROM cand k
LEFT JOIN city_med m ON m.city = k.city
CROSS JOIN LATERAL (
    SELECT coalesce(abs(k.lat - m.lat) > 1.5 OR abs(k.lon - m.lon) > 1.5, false) AS is_outlier
) o;

-- ---------------------------------------------------------------------
-- 2. PIT клиента
-- Снимок на каждый момент загрузки (load_dts), в котором менялся профиль
-- или адрес. В строке указаны load_dts актуальных версий обоих саттелитов.
-- Состояние клиента на дату D:
--   SELECT p.*, sp.*, sa.*
--   FROM bv.pit_customer p
--   JOIN rv.s_customer_profile sp ON sp.hk_customer = p.hk_customer AND sp.load_dts = p.profile_load_dts
--   JOIN rv.s_customer_address sa ON sa.hk_customer = p.hk_customer AND sa.load_dts = p.address_load_dts
--   WHERE p.hk_customer = :hk
--     AND p.snapshot_dts = (SELECT max(snapshot_dts) FROM bv.pit_customer WHERE snapshot_dts <= :D);
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bv.pit_customer (
    hk_customer      char(64)    NOT NULL REFERENCES rv.h_customer,
    snapshot_dts     timestamptz NOT NULL,
    profile_load_dts timestamptz,
    address_load_dts timestamptz,
    PRIMARY KEY (hk_customer, snapshot_dts)
);
CREATE INDEX IF NOT EXISTS ix_pit_customer_snapshot ON bv.pit_customer (snapshot_dts);

CREATE OR REPLACE PROCEDURE bv.refresh_pit_customer()
LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    INSERT INTO bv.pit_customer (hk_customer, snapshot_dts, profile_load_dts, address_load_dts)
    SELECT hk_customer, snapshot_dts, profile_load_dts, address_load_dts
    FROM (
        SELECT h.hk_customer, s.snapshot_dts,
               (SELECT max(p.load_dts) FROM rv.s_customer_profile p
                 WHERE p.hk_customer = h.hk_customer AND p.load_dts <= s.snapshot_dts) AS profile_load_dts,
               (SELECT max(a.load_dts) FROM rv.s_customer_address a
                 WHERE a.hk_customer = h.hk_customer AND a.load_dts <= s.snapshot_dts) AS address_load_dts
        FROM rv.h_customer h
        CROSS JOIN (
            SELECT load_dts AS snapshot_dts FROM rv.s_customer_profile
            UNION
            SELECT load_dts FROM rv.s_customer_address
        ) s
        WHERE NOT EXISTS (SELECT 1 FROM bv.pit_customer x WHERE x.snapshot_dts = s.snapshot_dts)
    ) q
    WHERE profile_load_dts IS NOT NULL OR address_load_dts IS NOT NULL
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'pit_customer: +%', n;
END;
$$;

-- ---------------------------------------------------------------------
-- 3. Bridge: строка заказа с ключами клиента, филиала, товара и датой заказа.
-- Строки заказов не меняются, поэтому достаточно дозаписи новых.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bv.bridge_order_line (
    hk_l_order_item char(64)    PRIMARY KEY,
    hk_order        char(64)    NOT NULL,
    hk_customer     char(64),
    hk_branch       char(64),
    hk_item         char(64)    NOT NULL,
    order_date      date,
    load_dts        timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_bridge_customer ON bv.bridge_order_line (hk_customer);
CREATE INDEX IF NOT EXISTS ix_bridge_branch   ON bv.bridge_order_line (hk_branch);
CREATE INDEX IF NOT EXISTS ix_bridge_item     ON bv.bridge_order_line (hk_item);
CREATE INDEX IF NOT EXISTS ix_bridge_date     ON bv.bridge_order_line (order_date);

CREATE OR REPLACE PROCEDURE bv.refresh_bridge_order_line()
LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    INSERT INTO bv.bridge_order_line
        (hk_l_order_item, hk_order, hk_customer, hk_branch, hk_item, order_date, load_dts)
    SELECT li.hk_l_order_item, li.hk_order, lc.hk_customer, lb.hk_branch, li.hk_item,
           so.order_date::date, li.load_dts
    FROM rv.l_order_item li
    LEFT JOIN LATERAL (
        SELECT l.hk_customer FROM rv.l_order_customer l
        WHERE l.hk_order = li.hk_order ORDER BY l.load_dts DESC LIMIT 1
    ) lc ON true
    LEFT JOIN LATERAL (
        SELECT l.hk_branch FROM rv.l_order_branch l
        WHERE l.hk_order = li.hk_order ORDER BY l.load_dts DESC LIMIT 1
    ) lb ON true
    LEFT JOIN LATERAL (
        SELECT s.order_date FROM rv.s_order s
        WHERE s.hk_order = li.hk_order ORDER BY s.load_dts DESC LIMIT 1
    ) so ON true
    WHERE NOT EXISTS (
        SELECT 1 FROM bv.bridge_order_line b WHERE b.hk_l_order_item = li.hk_l_order_item
    );
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'bridge_order_line: +%', n;
END;
$$;

-- ---------------------------------------------------------------------
-- 4. Расчётные поля строки заказа
-- Установлено профилированием: TOTALPRICE = фактическая сумма строки
-- (сумма по заказу = TOTALBASKET в 100 % случаев), UNITPRICE = прайсовая цена.
-- list_amount = amount * unitprice  (сумма по прайсу)
-- price_ratio = totalprice / list_amount  (<1 дешевле прайса, >1 дороже)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW bv.v_order_line AS
SELECT hk_l_order_item, hk_order, hk_item, orderdetailid,
       amount, unitprice, totalprice,
       amount * unitprice                                         AS list_amount,
       totalprice - amount * unitprice                            AS price_diff,
       round(totalprice / NULLIF(amount * unitprice, 0), 4)       AS price_ratio
FROM rv.l_order_item;

-- ---------------------------------------------------------------------
-- 5. RFM
-- Дата отсчёта = последняя дата заказа в данных + 1 день (а не now():
-- данные синтетические и заканчиваются в 2023 году).
-- Оценки 1..5 по квинтилям; для Recency 5 = недавно купил.
-- ---------------------------------------------------------------------
DROP MATERIALIZED VIEW IF EXISTS bv.customer_rfm;
CREATE MATERIALIZED VIEW bv.customer_rfm AS
WITH o AS (
    SELECT DISTINCT ON (hk_order) hk_order, order_date::date AS order_date, totalbasket
    FROM rv.s_order
    ORDER BY hk_order, load_dts DESC
),
c AS (
    SELECT DISTINCT ON (hk_order) hk_order, hk_customer
    FROM rv.l_order_customer
    ORDER BY hk_order, load_dts DESC
),
asof AS (
    SELECT max(order_date) + 1 AS as_of FROM o
),
agg AS (
    SELECT c.hk_customer,
           (SELECT as_of FROM asof) - max(o.order_date) AS recency_days,
           count(*)                                      AS frequency,
           sum(o.totalbasket)                            AS monetary
    FROM o JOIN c USING (hk_order)
    GROUP BY c.hk_customer
),
scored AS (
    SELECT agg.*,
           ntile(5) OVER (ORDER BY recency_days DESC) AS r_score,
           ntile(5) OVER (ORDER BY frequency, monetary) AS f_score,
           ntile(5) OVER (ORDER BY monetary)           AS m_score
    FROM agg
)
SELECT hk_customer, recency_days, frequency, monetary, r_score, f_score, m_score,
       CASE
           WHEN r_score >= 4 AND f_score >= 4 THEN 'Champions'
           WHEN f_score >= 4                  THEN 'Loyal'
           WHEN r_score >= 4 AND f_score <= 2 THEN 'New / Recent'
           WHEN r_score <= 2 AND f_score >= 3 THEN 'At risk'
           WHEN r_score <= 2 AND f_score <= 2 THEN 'Lost'
           ELSE 'Regular'
       END AS segment
FROM scored;

CREATE UNIQUE INDEX IF NOT EXISTS ux_customer_rfm ON bv.customer_rfm (hk_customer);

-- ---------------------------------------------------------------------
-- 6. Обновление Business Vault целиком
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE bv.refresh_business_vault()
LANGUAGE plpgsql AS $$
BEGIN
    CALL bv.refresh_pit_customer();
    CALL bv.refresh_bridge_order_line();
    REFRESH MATERIALIZED VIEW bv.customer_rfm;
    RAISE NOTICE 'customer_rfm refreshed';
END;
$$;
