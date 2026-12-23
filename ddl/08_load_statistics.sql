-- ---------------------------------------------------------------------
-- Статистика загрузок staging-порций для отчётов Metabase.
-- Каждая строка описывает один источник в одной порции.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl.load_statistics (
    batch_id       bigint NOT NULL,
    source_table   text NOT NULL,
    rows_loaded    bigint NOT NULL,
    started_at     timestamptz NOT NULL,
    finished_at    timestamptz NOT NULL,
    duration_ms    bigint NOT NULL,
    status         text NOT NULL DEFAULT 'success',
    PRIMARY KEY (batch_id, source_table)
);

CREATE INDEX IF NOT EXISTS ix_load_statistics_finished
    ON etl.load_statistics (finished_at);

-- Полное время выполнения batch flow: staging + Raw Vault +
-- Business Vault + витрины.
CREATE TABLE IF NOT EXISTS etl.batch_load_statistics (
    batch_id       bigint PRIMARY KEY,
    kind           text,
    started_at     timestamptz NOT NULL,
    finished_at    timestamptz NOT NULL,
    duration_ms    bigint NOT NULL,
    status         text NOT NULL DEFAULT 'success'
);

CREATE INDEX IF NOT EXISTS ix_batch_load_statistics_finished
    ON etl.batch_load_statistics (finished_at);

-- Детальная витрина для Metabase.
CREATE OR REPLACE VIEW mart.v_load_statistics AS
SELECT s.batch_id,
       b.load_dts,
       s.source_table,
       s.rows_loaded,
       s.started_at,
       s.finished_at,
       s.duration_ms,
       round(s.duration_ms / 1000.0, 3) AS duration_s,
       s.status
FROM etl.load_statistics s
JOIN etl.batch_registry b USING (batch_id);

-- Сводная витрина: одна строка на порцию.
DROP VIEW IF EXISTS mart.v_batch_load_stats;
DROP VIEW IF EXISTS mart.v_batch_load_statistics;
CREATE OR REPLACE VIEW mart.v_batch_load_statistics AS
WITH src AS (
    SELECT batch_id,
           count(*) AS sources_loaded,
           sum(rows_loaded) AS total_rows_loaded,
           min(started_at) AS started_at,
           max(finished_at) AS finished_at,
           coalesce(sum(duration_ms), 0) AS duration_ms,
           bool_and(status = 'success') AS all_success
    FROM etl.load_statistics
    GROUP BY batch_id
),
counts AS (
    SELECT batch_id,
           sum(rows_loaded) FILTER (WHERE source_table = 'customers') AS customers_rows,
           sum(rows_loaded) FILTER (WHERE source_table = 'orders') AS orders_rows,
           sum(rows_loaded) FILTER (WHERE source_table = 'order_details') AS order_details_rows,
           sum(rows_loaded) FILTER (WHERE source_table = 'categories') AS categories_rows,
           sum(rows_loaded) FILTER (WHERE source_table = 'branches') AS branches_rows
    FROM etl.load_statistics
    GROUP BY batch_id
)
SELECT b.batch_id,
       b.load_dts,
       coalesce(s.sources_loaded, 0) AS sources_loaded,
       coalesce(s.total_rows_loaded, 0) AS total_rows_loaded,
       coalesce(c.customers_rows, 0) AS customers_rows,
       coalesce(c.orders_rows, 0) AS orders_rows,
       coalesce(c.order_details_rows, 0) AS order_details_rows,
       coalesce(c.categories_rows, 0) AS categories_rows,
       coalesce(c.branches_rows, 0) AS branches_rows,
       coalesce(fl.started_at, s.started_at) AS started_at,
       coalesce(fl.finished_at, s.finished_at) AS finished_at,
       coalesce(fl.duration_ms, s.duration_ms, 0) AS duration_ms,
       round(coalesce(fl.duration_ms, s.duration_ms, 0) / 1000.0, 3) AS duration_s,
      fl.kind,
       CASE
           WHEN fl.batch_id IS NOT NULL THEN fl.status
           WHEN s.batch_id IS NULL THEN 'not_recorded'
           WHEN s.all_success THEN 'success'
           ELSE 'failed'
       END AS status
FROM etl.batch_registry b
LEFT JOIN src s USING (batch_id)
LEFT JOIN counts c USING (batch_id)
LEFT JOIN etl.batch_load_statistics fl USING (batch_id);

-- Короткое имя для совместимости с простыми запросами в Metabase.
CREATE OR REPLACE VIEW mart.v_batch_load_stats AS
SELECT * FROM mart.v_batch_load_statistics;
