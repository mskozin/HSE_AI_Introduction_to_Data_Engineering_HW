-- Пользователь только для чтения витрины, под ним подключается Superset.
-- Пароль задаётся в .env.example и совпадает с BI_PASSWORD.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        EXECUTE 'CREATE ROLE bi_reader LOGIN PASSWORD ''bi_password''';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE p450_dm TO bi_reader;
GRANT USAGE ON SCHEMA dm TO bi_reader;
