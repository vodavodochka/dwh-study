-- =====================================================================
-- Роль только для чтения под BI (Metabase). Видит только витрину:
-- сырые данные клиентов (Raw Vault, staging) для BI недоступны.
-- Запуск: psql $DB -v ON_ERROR_STOP=1 -f 13_bi_reader.sql
-- =====================================================================
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        CREATE ROLE bi_reader LOGIN PASSWORD 'bi_reader';
    END IF;
END $$;

GRANT CONNECT ON DATABASE dv TO bi_reader;

GRANT USAGE ON SCHEMA mart TO bi_reader;
GRANT USAGE ON SCHEMA etl TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA mart TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA etl TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA mart GRANT SELECT ON TABLES TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA etl GRANT SELECT ON TABLES TO bi_reader;
