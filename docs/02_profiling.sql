-- =====================================================================
-- Профилирование staging. Запускать после load_staging.py.
-- Каждый запрос подписан гипотезой, которую проверяет.
-- Если загружен сэмпл заказов, проверки 3 и 4 покажут «висячие» ссылки
-- только по тем заказам, что в сэмпле: это нормально.
-- =====================================================================

-- 0. Счётчики строк
SELECT 'customers' AS t, count(*) FROM stg.customers
UNION ALL SELECT 'categories',    count(*) FROM stg.categories
UNION ALL SELECT 'branches',      count(*) FROM stg.branches
UNION ALL SELECT 'orders',        count(*) FROM stg.orders
UNION ALL SELECT 'order_details', count(*) FROM stg.order_details;

-- 1a. Branches: сколько строк (городов) на один филиал
SELECT count(*) AS rows_total,
       count(DISTINCT branch_id) AS branches,
       count(DISTINCT town)      AS towns
FROM stg.branches;

-- 1b. Branches: у каждого branch_id одно ли значение branch_town?
SELECT branch_id, count(DISTINCT branch_town) AS n_branch_towns
FROM stg.branches
GROUP BY branch_id
HAVING count(DISTINCT branch_town) > 1
LIMIT 20;

-- 1c. Branches: есть ли у каждого филиала строка, где town = branch_town
--     (из неё берём координаты филиала). Показываем филиалы БЕЗ такой строки.
SELECT b.branch_id, min(b.branch_town) AS branch_town
FROM stg.branches b
GROUP BY b.branch_id
HAVING NOT bool_or(upper(trim(b.town)) = upper(trim(b.branch_town)))
LIMIT 20;

-- 2. Branches: TOWN уникален?
SELECT town, count(*) FROM stg.branches GROUP BY town HAVING count(*) > 1 LIMIT 20;

-- 2b. Уникальность бизнес-ключей в справочниках и заказах
SELECT 'customers.userid'          AS k, count(*) - count(DISTINCT userid)        AS dups FROM stg.customers
UNION ALL SELECT 'categories.itemid',        count(*) - count(DISTINCT itemid)         FROM stg.categories
UNION ALL SELECT 'orders.orderid',           count(*) - count(DISTINCT orderid)        FROM stg.orders
UNION ALL SELECT 'order_details.orderdetailid', count(*) - count(DISTINCT orderdetailid) FROM stg.order_details;

-- 3. Orders: висячие ссылки на клиентов и филиалы
SELECT 'orders -> customers' AS link, count(*) AS orphans
FROM stg.orders o
LEFT JOIN (SELECT DISTINCT userid FROM stg.customers) c ON c.userid = o.userid
WHERE c.userid IS NULL
UNION ALL
SELECT 'orders -> branches', count(*)
FROM stg.orders o
LEFT JOIN (SELECT DISTINCT branch_id FROM stg.branches) b ON b.branch_id = o.branch_id
WHERE b.branch_id IS NULL;

-- 4. Order_Details: висячие ссылки на заказы и товары
SELECT 'details -> orders' AS link, count(*) AS orphans
FROM stg.order_details d
LEFT JOIN (SELECT DISTINCT orderid FROM stg.orders) o ON o.orderid = d.orderid
WHERE o.orderid IS NULL
UNION ALL
SELECT 'details -> items', count(*)
FROM stg.order_details d
LEFT JOIN (SELECT DISTINCT itemid FROM stg.categories) c ON c.itemid = d.itemid
WHERE c.itemid IS NULL;

-- 5. ITEMID <-> ITEMCODE: совпадают ли пары в Order_Details и Categories
SELECT count(*) AS mismatched_pairs
FROM stg.order_details d
JOIN stg.categories c ON c.itemid = d.itemid
WHERE c.itemcode IS DISTINCT FROM d.itemcode;

-- 6. Деньги: что такое TOTALPRICE и как соотносится с TOTALBASKET
--    Для каждого заказа: сумма TOTALPRICE, сумма AMOUNT*UNITPRICE, TOTALBASKET.
WITH d AS (
    SELECT orderid,
           sum(rv.to_num(totalprice))                       AS sum_totalprice,
           sum(rv.to_num(amount) * rv.to_num(unitprice))    AS sum_amount_x_price
    FROM stg.order_details
    GROUP BY orderid
)
SELECT count(*) AS orders_compared,
       count(*) FILTER (WHERE abs(d.sum_totalprice    - rv.to_num(o.totalbasket)) < 0.05) AS match_totalprice,
       count(*) FILTER (WHERE abs(d.sum_amount_x_price - rv.to_num(o.totalbasket)) < 0.05) AS match_amount_x_price
FROM stg.orders o
JOIN d ON d.orderid = o.orderid;

-- 6b. Построчно: насколько TOTALPRICE расходится с AMOUNT*UNITPRICE
SELECT round(rv.to_num(totalprice) / NULLIF(rv.to_num(amount) * rv.to_num(unitprice), 0), 2) AS ratio,
       count(*)
FROM stg.order_details
GROUP BY 1
ORDER BY 2 DESC
LIMIT 20;

-- 7. Пустые значения по ключевым полям
SELECT 'orders.userid null'   AS chk, count(*) FROM stg.orders  WHERE coalesce(trim(userid),'')   = ''
UNION ALL SELECT 'orders.branch_id null',     count(*) FROM stg.orders  WHERE coalesce(trim(branch_id),'') = ''
UNION ALL SELECT 'orders.date_ null',         count(*) FROM stg.orders  WHERE coalesce(trim(date_),'')     = ''
UNION ALL SELECT 'details.itemid null',       count(*) FROM stg.order_details WHERE coalesce(trim(itemid),'') = ''
UNION ALL SELECT 'customers.birthdate null',  count(*) FROM stg.customers WHERE coalesce(trim(userbirthdate),'') = '';

-- 8. Диапазон дат заказов (понадобится для dim_date)
SELECT min(date_::timestamp) AS min_date, max(date_::timestamp) AS max_date
FROM stg.orders
WHERE date_ ~ '^\d{4}-\d{2}-\d{2}';

-- =====================================================================
-- 9. Диагностика: заказы с branch_id, которого нет в Branches (~31 %)
-- =====================================================================

-- 9a. Сколько разных «висячих» branch_id и сколько заказов на них
SELECT count(DISTINCT o.branch_id) AS orphan_branch_ids, count(*) AS orphan_orders
FROM stg.orders o
WHERE NOT EXISTS (SELECT 1 FROM stg.branches b WHERE b.branch_id = o.branch_id);

-- 9b. Топ висячих branch_id
SELECT o.branch_id, count(*) AS orders
FROM stg.orders o
WHERE NOT EXISTS (SELECT 1 FROM stg.branches b WHERE b.branch_id = o.branch_id)
GROUP BY o.branch_id ORDER BY 2 DESC LIMIT 20;

-- 9c. Совпадают ли они с Branches по части до дефиса (код) или после (суффикс)?
SELECT count(*) AS orphan_orders,
       count(*) FILTER (WHERE EXISTS (SELECT 1 FROM stg.branches b
            WHERE split_part(b.branch_id,'-',1) = split_part(o.branch_id,'-',1))) AS match_prefix,
       count(*) FILTER (WHERE EXISTS (SELECT 1 FROM stg.branches b
            WHERE split_part(b.branch_id,'-',2) = split_part(o.branch_id,'-',2))) AS match_suffix
FROM stg.orders o
WHERE NOT EXISTS (SELECT 1 FROM stg.branches b WHERE b.branch_id = o.branch_id);

-- 9d. Паттерны формата branch_id: Orders против Branches
SELECT 'orders' AS src, regexp_replace(branch_id,'[0-9]','9','g') AS pattern, count(*)
FROM stg.orders GROUP BY 2
UNION ALL
SELECT 'branches', regexp_replace(branch_id,'[0-9]','9','g'), count(*)
FROM stg.branches GROUP BY 2
ORDER BY 1, 3 DESC;

-- 9e. Шесть филиалов без строки town = branch_town: их города
SELECT branch_id, branch_town, town, city
FROM stg.branches
WHERE branch_id IN ('345-MA2','244-MA2','540-KI1','447-MA1','739-KI2','343-KU2')
ORDER BY branch_id, town;