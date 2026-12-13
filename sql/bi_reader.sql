-- Run as the PostgreSQL owner (admin). Set the login password separately with:
--   docker exec -it bigdata-postgres psql -U admin -d news_dw
--   \password bi_reader

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        CREATE ROLE bi_reader LOGIN;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA gold TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA gold
    GRANT SELECT ON TABLES TO bi_reader;

DO $$
BEGIN
    IF to_regclass('public.source_articles') IS NOT NULL THEN
        EXECUTE 'REVOKE ALL ON TABLE public.source_articles FROM bi_reader, PUBLIC';
    END IF;
END
$$;
