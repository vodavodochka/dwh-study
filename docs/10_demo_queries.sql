-- =====================================================================
-- Запросы для отчёта и BI.
-- Часть A: демонстрация историчности (после «волны» изменений клиентов).
-- Часть B: 5 бизнес-вопросов (готовые SQL-вопросы для Metabase).
-- =====================================================================

-- =====================  ЧАСТЬ A: историчность  =====================

-- A1. Сколько версий у клиентов в саттелитах (hash_diff работает)
SELECT 'profile' AS satellite, versions, count(*) AS customers
FROM (SELECT hk_customer, count(*) AS versions FROM rv.s_customer_profile GROUP BY 1) t
GROUP BY versions
UNION ALL
SELECT 'address', versions, count(*)
FROM (SELECT hk_customer, count(*) AS versions FROM rv.s_customer_address GROUP BY 1) t
GROUP BY versions
ORDER BY satellite, versions;

-- A2. Один клиент со сменой адреса: состояние на каждый снимок PIT
WITH ch AS (
    SELECT hk_customer FROM rv.s_customer_address
    GROUP BY hk_customer HAVING count(*) > 1 LIMIT 1
)
SELECT p.snapshot_dts, sa.region, sa.city, sa.town, sa.district
FROM bv.pit_customer p
JOIN ch USING (hk_customer)
JOIN rv.s_customer_address sa
  ON sa.hk_customer = p.hk_customer AND sa.load_dts = p.address_load_dts
ORDER BY p.snapshot_dts;

-- A3. SCD2: версии измерения этого клиента и сколько строк факта привязано к каждой
WITH ch AS (
    SELECT hk_customer FROM rv.s_customer_address
    GROUP BY hk_customer HAVING count(*) > 1 LIMIT 1
)
SELECT d.customer_key, d.valid_from, d.valid_to, d.is_current, d.region, d.city,
       count(f.*) AS fact_rows
FROM mart.dim_customer d
JOIN ch USING (hk_customer)
LEFT JOIN mart.fact_sales f ON f.customer_key = d.customer_key
GROUP BY d.customer_key, d.valid_from, d.valid_to, d.is_current, d.region, d.city
ORDER BY d.valid_from;

-- A4. Эффект SCD2: выручка по региону клиента «на момент заказа» и «сейчас»
WITH f AS (
    SELECT dc.region AS region_at_order, cur.region AS region_now, f.line_amount
    FROM mart.fact_sales f
    JOIN mart.dim_customer dc  ON dc.customer_key = f.customer_key
    JOIN mart.dim_customer cur ON cur.hk_customer = dc.hk_customer AND cur.is_current
)
SELECT count(*) AS fact_rows,
       count(*) FILTER (WHERE region_at_order <> region_now) AS rows_with_region_changed,
       round(sum(line_amount) FILTER (WHERE region_at_order <> region_now), 2) AS revenue_with_region_changed
FROM f;

-- =====================  ЧАСТЬ B: бизнес-вопросы  =====================

-- B1. Динамика продаж по месяцам
SELECT d.year_month, round(sum(f.line_amount), 2) AS revenue, count(DISTINCT f.order_id) AS orders
FROM mart.fact_sales f JOIN mart.dim_date d USING (date_key)
GROUP BY d.year_month ORDER BY d.year_month;

-- B1b. Продажи по регионам филиалов и месяцам
SELECT d.year_month, b.region, round(sum(f.line_amount), 2) AS revenue
FROM mart.fact_sales f
JOIN mart.dim_date d   USING (date_key)
JOIN mart.dim_branch b USING (branch_key)
GROUP BY d.year_month, b.region ORDER BY d.year_month, revenue DESC;

-- B2. Категории (1-й уровень) и бренды по выручке
SELECT i.category1, round(sum(f.line_amount), 2) AS revenue
FROM mart.fact_sales f JOIN mart.dim_item i USING (item_key)
GROUP BY i.category1 ORDER BY revenue DESC;

SELECT i.brand, round(sum(f.line_amount), 2) AS revenue
FROM mart.fact_sales f JOIN mart.dim_item i USING (item_key)
GROUP BY i.brand ORDER BY revenue DESC LIMIT 20;

-- B3. RFM-сегменты (по текущей версии клиента)
SELECT segment, count(*) AS customers,
       round(avg(recency_days), 0) AS avg_recency_days,
       round(avg(frequency), 1)    AS avg_frequency,
       round(avg(monetary), 2)     AS avg_monetary
FROM mart.v_customer_rfm GROUP BY segment ORDER BY customers DESC;

-- B4. Демографический состав покупателей (поколение x пол, по текущим версиям)
SELECT generation, gender, count(*) AS customers
FROM mart.dim_customer
WHERE is_current AND customer_key <> -1
GROUP BY generation, gender ORDER BY generation, gender;

-- B5. Продуктивность филиалов с координатами (для карты)
SELECT b.branch_id, b.branch_town, b.region, b.lat, b.lon,
       round(sum(f.line_amount), 2) AS revenue,
       count(DISTINCT f.order_id)   AS orders
FROM mart.fact_sales f JOIN mart.dim_branch b USING (branch_key)
WHERE b.branch_key <> -1
GROUP BY b.branch_id, b.branch_town, b.region, b.lat, b.lon
ORDER BY revenue DESC;

-- =====================  ЧАСТЬ C: статистика загрузок  =====================

-- C1. Сводка по всем порциям
SELECT *
FROM mart.v_batch_load_statistics
ORDER BY load_dts, batch_id;

-- C2. Последняя загрузка и объём данных по источникам
SELECT batch_id, source_table, rows_loaded, duration_s, status, finished_at
FROM mart.v_load_statistics
ORDER BY finished_at DESC, batch_id, source_table;

