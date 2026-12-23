-- =====================================================================
-- Загрузка Raw Vault из staging одной порции (batch_id).
--
--   CALL rv.load_raw_vault(0);   -- справочники
--   CALL rv.load_raw_vault(1);   -- первая порция заказов
--
-- Идемпотентно: повторный вызов с тем же batch_id ничего не меняет.
--   * хабы и линки: ON CONFLICT DO NOTHING
--   * саттелиты: новая строка только если hash_diff отличается от последней версии
-- Порядок: хабы -> линки -> саттелиты -> референс.
-- Хабы грузятся из ВСЕХ источников, где встречается ключ (в т.ч. из заказов),
-- поэтому «призрачные» филиалы попадают в H_BRANCH без саттелита.
-- =====================================================================

-- Нормализация бизнес-ключа: турецкие буквы -> ASCII, trim, upper.
-- Нужна для branch_id: в Orders суффикс с İ/Ş/Ü/Ç/Ğ,
-- в Branches тот же ключ в ASCII. Исходное написание остаётся в staging.
CREATE OR REPLACE FUNCTION rv.norm_key(v text)
RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT upper(trim(translate(v, 'İıŞşÜüÇçĞğÖö', 'IiSsUuCcGgOo')));
$$;

-- Гибкий разбор даты: ISO ('1965-03-29' / '1965-03-29 00:00:00'),
-- 'DD.MM.YYYY' и 'DD/MM/YYYY'. Нераспознанное -> NULL.
CREATE OR REPLACE FUNCTION rv.to_date_flex(v text)
RETURNS date
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE
        WHEN trim(v) ~ '^\d{4}-\d{2}-\d{2}'   THEN substr(trim(v), 1, 10)::date
        WHEN trim(v) ~ '^\d{2}\.\d{2}\.\d{4}' THEN to_date(substr(trim(v), 1, 10), 'DD.MM.YYYY')
        WHEN trim(v) ~ '^\d{2}/\d{2}/\d{4}'   THEN to_date(substr(trim(v), 1, 10), 'DD/MM/YYYY')
    END;
$$;

CREATE OR REPLACE PROCEDURE rv.load_raw_vault(p_batch_id bigint)
LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    -- ================= ХАБЫ =================
    INSERT INTO rv.h_customer (hk_customer, userid, load_dts, record_source)
    SELECT DISTINCT ON (hk) hk, bk, load_dts, record_source
    FROM (
        SELECT rv.hash_key(userid) AS hk, trim(userid) AS bk, load_dts, record_source
        FROM stg.customers WHERE batch_id = p_batch_id
        UNION ALL
        SELECT rv.hash_key(userid), trim(userid), load_dts, record_source
        FROM stg.orders WHERE batch_id = p_batch_id
    ) s
    WHERE bk <> ''
    ORDER BY hk, load_dts
    ON CONFLICT (hk_customer) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'h_customer: +%', n;

    INSERT INTO rv.h_order (hk_order, orderid, load_dts, record_source)
    SELECT DISTINCT ON (hk) hk, bk, load_dts, record_source
    FROM (
        SELECT rv.hash_key(orderid) AS hk, trim(orderid) AS bk, load_dts, record_source
        FROM stg.orders WHERE batch_id = p_batch_id
        UNION ALL
        SELECT rv.hash_key(orderid), trim(orderid), load_dts, record_source
        FROM stg.order_details WHERE batch_id = p_batch_id
    ) s
    WHERE bk <> ''
    ORDER BY hk, load_dts
    ON CONFLICT (hk_order) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'h_order: +%', n;

    INSERT INTO rv.h_item (hk_item, itemid, load_dts, record_source)
    SELECT DISTINCT ON (hk) hk, bk, load_dts, record_source
    FROM (
        SELECT rv.hash_key(itemid) AS hk, trim(itemid) AS bk, load_dts, record_source
        FROM stg.categories WHERE batch_id = p_batch_id
        UNION ALL
        SELECT rv.hash_key(itemid), trim(itemid), load_dts, record_source
        FROM stg.order_details WHERE batch_id = p_batch_id
    ) s
    WHERE bk <> ''
    ORDER BY hk, load_dts
    ON CONFLICT (hk_item) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'h_item: +%', n;

    INSERT INTO rv.h_branch (hk_branch, branch_id, load_dts, record_source)
    SELECT DISTINCT ON (hk) hk, bk, load_dts, record_source
    FROM (
        SELECT rv.hash_key(rv.norm_key(branch_id)) AS hk, rv.norm_key(branch_id) AS bk, load_dts, record_source
        FROM stg.branches WHERE batch_id = p_batch_id
        UNION ALL
        SELECT rv.hash_key(rv.norm_key(branch_id)), rv.norm_key(branch_id), load_dts, record_source
        FROM stg.orders WHERE batch_id = p_batch_id
    ) s
    WHERE bk <> ''
    ORDER BY hk, load_dts
    ON CONFLICT (hk_branch) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'h_branch: +%', n;

    -- ================= ЛИНКИ =================
    INSERT INTO rv.l_order_customer
        (hk_l_order_customer, hk_order, hk_customer, load_dts, record_source)
    SELECT DISTINCT ON (rv.hash_key(orderid, userid))
           rv.hash_key(orderid, userid), rv.hash_key(orderid), rv.hash_key(userid),
           load_dts, record_source
    FROM stg.orders
    WHERE batch_id = p_batch_id
      AND nullif(trim(orderid), '') IS NOT NULL
      AND nullif(trim(userid), '')  IS NOT NULL
    ORDER BY rv.hash_key(orderid, userid), load_dts
    ON CONFLICT (hk_l_order_customer) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'l_order_customer: +%', n;

    INSERT INTO rv.l_order_branch
        (hk_l_order_branch, hk_order, hk_branch, load_dts, record_source)
    SELECT DISTINCT ON (rv.hash_key(orderid, rv.norm_key(branch_id)))
           rv.hash_key(orderid, rv.norm_key(branch_id)), rv.hash_key(orderid), rv.hash_key(rv.norm_key(branch_id)),
           load_dts, record_source
    FROM stg.orders
    WHERE batch_id = p_batch_id
      AND nullif(trim(orderid), '')   IS NOT NULL
      AND nullif(rv.norm_key(branch_id), '') IS NOT NULL
    ORDER BY rv.hash_key(orderid, rv.norm_key(branch_id)), load_dts
    ON CONFLICT (hk_l_order_branch) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'l_order_branch: +%', n;

    INSERT INTO rv.l_order_item
        (hk_l_order_item, hk_order, hk_item, orderdetailid,
         amount, unitprice, totalprice, load_dts, record_source)
    SELECT DISTINCT ON (rv.hash_key(orderid, itemid, orderdetailid))
           rv.hash_key(orderid, itemid, orderdetailid),
           rv.hash_key(orderid), rv.hash_key(itemid), trim(orderdetailid),
           rv.to_num(amount), rv.to_num(unitprice), rv.to_num(totalprice),
           load_dts, record_source
    FROM stg.order_details
    WHERE batch_id = p_batch_id
      AND nullif(trim(orderid), '')       IS NOT NULL
      AND nullif(trim(itemid), '')        IS NOT NULL
      AND nullif(trim(orderdetailid), '') IS NOT NULL
    ORDER BY rv.hash_key(orderid, itemid, orderdetailid), load_dts
    ON CONFLICT (hk_l_order_item) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'l_order_item: +%', n;

    -- ================= САТТЕЛИТЫ =================
    -- Шаблон: берём последнюю версию ключа в порции, сравниваем hash_diff
    -- с текущей версией в саттелите, вставляем только при отличии.

    -- S_CUSTOMER_PROFILE
    WITH src AS (
        SELECT DISTINCT ON (hk) hk, load_dts, record_source, username, namesurname,
               status, gender, birthdate,
               rv.hash_diff(username, namesurname, status, gender, birthdate_raw) AS hd
        FROM (
            SELECT rv.hash_key(userid) AS hk, load_dts, record_source,
                   username_ AS username, namesurname, status_ AS status,
                   usergender AS gender, userbirthdate AS birthdate_raw,
                   rv.to_date_flex(userbirthdate) AS birthdate
            FROM stg.customers
            WHERE batch_id = p_batch_id AND nullif(trim(userid), '') IS NOT NULL
        ) x
        ORDER BY hk, load_dts DESC
    )
    INSERT INTO rv.s_customer_profile
        (hk_customer, load_dts, hash_diff, record_source,
         username, namesurname, status, gender, birthdate)
    SELECT s.hk, s.load_dts, s.hd, s.record_source,
           s.username, s.namesurname, s.status, s.gender, s.birthdate
    FROM src s
    LEFT JOIN LATERAL (
        SELECT t.hash_diff FROM rv.s_customer_profile t
        WHERE t.hk_customer = s.hk AND t.load_dts <= s.load_dts
        ORDER BY t.load_dts DESC LIMIT 1
    ) cur ON true
    WHERE cur.hash_diff IS DISTINCT FROM s.hd
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 's_customer_profile: +%', n;

    -- S_CUSTOMER_ADDRESS
    WITH src AS (
        SELECT DISTINCT ON (hk) hk, load_dts, record_source, region, city, town,
               district, addresstext,
               rv.hash_diff(region, city, town, district, addresstext) AS hd
        FROM (
            SELECT rv.hash_key(userid) AS hk, load_dts, record_source,
                   region, city, town, district, addresstext
            FROM stg.customers
            WHERE batch_id = p_batch_id AND nullif(trim(userid), '') IS NOT NULL
        ) x
        ORDER BY hk, load_dts DESC
    )
    INSERT INTO rv.s_customer_address
        (hk_customer, load_dts, hash_diff, record_source,
         region, city, town, district, addresstext)
    SELECT s.hk, s.load_dts, s.hd, s.record_source,
           s.region, s.city, s.town, s.district, s.addresstext
    FROM src s
    LEFT JOIN LATERAL (
        SELECT t.hash_diff FROM rv.s_customer_address t
        WHERE t.hk_customer = s.hk AND t.load_dts <= s.load_dts
        ORDER BY t.load_dts DESC LIMIT 1
    ) cur ON true
    WHERE cur.hash_diff IS DISTINCT FROM s.hd
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 's_customer_address: +%', n;

    -- S_ORDER (имя клиента из Orders сознательно не берём: битая кодировка, дубль Customers)
    WITH src AS (
        SELECT DISTINCT ON (hk) hk, load_dts, record_source, order_date, totalbasket,
               rv.hash_diff(order_date::text, totalbasket::text) AS hd
        FROM (
            SELECT rv.hash_key(orderid) AS hk, load_dts, record_source,
                   CASE WHEN date_ ~ '^\d{4}-\d{2}-\d{2}' THEN date_::timestamp END AS order_date,
                   round(rv.to_num(totalbasket), 2) AS totalbasket
            FROM stg.orders
            WHERE batch_id = p_batch_id AND nullif(trim(orderid), '') IS NOT NULL
        ) x
        ORDER BY hk, load_dts DESC
    )
    INSERT INTO rv.s_order
        (hk_order, load_dts, hash_diff, record_source, order_date, totalbasket)
    SELECT s.hk, s.load_dts, s.hd, s.record_source, s.order_date, s.totalbasket
    FROM src s
    LEFT JOIN LATERAL (
        SELECT t.hash_diff FROM rv.s_order t
        WHERE t.hk_order = s.hk AND t.load_dts <= s.load_dts
        ORDER BY t.load_dts DESC LIMIT 1
    ) cur ON true
    WHERE cur.hash_diff IS DISTINCT FROM s.hd
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 's_order: +%', n;

    -- S_ITEM
    WITH src AS (
        SELECT DISTINCT ON (hk) hk, load_dts, record_source,
               itemcode, itemname, brand,
               category1, category1_id, category2, category2_id,
               category3, category3_id, category4, category4_id,
               rv.hash_diff(itemcode, itemname, brand,
                            category1, category1_id, category2, category2_id,
                            category3, category3_id, category4, category4_id) AS hd
        FROM (
            SELECT rv.hash_key(itemid) AS hk, c.*
            FROM stg.categories c
            WHERE batch_id = p_batch_id AND nullif(trim(itemid), '') IS NOT NULL
        ) x
        ORDER BY hk, load_dts DESC
    )
    INSERT INTO rv.s_item
        (hk_item, load_dts, hash_diff, record_source, itemcode, itemname, brand,
         category1, category1_id, category2, category2_id,
         category3, category3_id, category4, category4_id)
    SELECT s.hk, s.load_dts, s.hd, s.record_source, s.itemcode, s.itemname, s.brand,
           s.category1, s.category1_id, s.category2, s.category2_id,
           s.category3, s.category3_id, s.category4, s.category4_id
    FROM src s
    LEFT JOIN LATERAL (
        SELECT t.hash_diff FROM rv.s_item t
        WHERE t.hk_item = s.hk AND t.load_dts <= s.load_dts
        ORDER BY t.load_dts DESC LIMIT 1
    ) cur ON true
    WHERE cur.hash_diff IS DISTINCT FROM s.hd
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 's_item: +%', n;

    -- S_BRANCH: по одной записи на branch_id (branch_town одинаков для всех его городов)
    WITH src AS (
        SELECT DISTINCT ON (hk) hk, load_dts, record_source, branch_town,
               rv.hash_diff(branch_town) AS hd
        FROM (
            SELECT rv.hash_key(rv.norm_key(branch_id)) AS hk, load_dts, record_source, branch_town
            FROM stg.branches
            WHERE batch_id = p_batch_id AND nullif(rv.norm_key(branch_id), '') IS NOT NULL
        ) x
        ORDER BY hk, load_dts DESC
    )
    INSERT INTO rv.s_branch (hk_branch, load_dts, hash_diff, record_source, branch_town)
    SELECT s.hk, s.load_dts, s.hd, s.record_source, s.branch_town
    FROM src s
    LEFT JOIN LATERAL (
        SELECT t.hash_diff FROM rv.s_branch t
        WHERE t.hk_branch = s.hk AND t.load_dts <= s.load_dts
        ORDER BY t.load_dts DESC LIMIT 1
    ) cur ON true
    WHERE cur.hash_diff IS DISTINCT FROM s.hd
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 's_branch: +%', n;

    -- ================= РЕФЕРЕНС town -> branch =================
    INSERT INTO rv.r_town_branch
        (town, branch_id, region, city, branch_town, lat_raw, lon_raw, load_dts, record_source)
    SELECT DISTINCT ON (trim(town))
           trim(town), rv.norm_key(branch_id), region, city, branch_town, lat, lon,
           load_dts, record_source
    FROM stg.branches
    WHERE batch_id = p_batch_id AND nullif(trim(town), '') IS NOT NULL
    ORDER BY trim(town), load_dts DESC
    ON CONFLICT (town) DO UPDATE
        SET branch_id = EXCLUDED.branch_id, region = EXCLUDED.region,
            city = EXCLUDED.city, branch_town = EXCLUDED.branch_town,
            lat_raw = EXCLUDED.lat_raw, lon_raw = EXCLUDED.lon_raw,
            load_dts = EXCLUDED.load_dts, record_source = EXCLUDED.record_source
        WHERE (r_town_branch.branch_id, r_town_branch.region, r_town_branch.city,
               r_town_branch.branch_town, r_town_branch.lat_raw, r_town_branch.lon_raw)
              IS DISTINCT FROM
              (EXCLUDED.branch_id, EXCLUDED.region, EXCLUDED.city,
               EXCLUDED.branch_town, EXCLUDED.lat_raw, EXCLUDED.lon_raw);
    GET DIAGNOSTICS n = ROW_COUNT; RAISE NOTICE 'r_town_branch: +/~%', n;
END;
$$;
