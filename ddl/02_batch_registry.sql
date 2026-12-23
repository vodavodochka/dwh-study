CREATE SCHEMA IF NOT EXISTS etl;

-- A stable load timestamp for each batch keeps re-runs idempotent.
CREATE TABLE IF NOT EXISTS etl.batch_registry (
    batch_id bigint PRIMARY KEY,
    load_dts timestamptz NOT NULL DEFAULT clock_timestamp()
);
