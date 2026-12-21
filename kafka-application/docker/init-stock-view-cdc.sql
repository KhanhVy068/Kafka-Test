\set ON_ERROR_STOP on
\getenv role STOCK_VIEW_CDC_USER
\getenv secret STOCK_VIEW_CDC_PASSWORD
\getenv pub STOCK_VIEW_CDC_PUBLICATION
\getenv db STOCK_VIEW_DB_NAME
BEGIN;
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
SELECT format('CREATE ROLE %I LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', :'role', :'secret')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=:'role')
\gexec
SELECT EXISTS (SELECT FROM pg_roles WHERE rolname=:'role' AND rolreplication AND rolcanlogin
              AND NOT rolsuper AND NOT rolcreatedb AND NOT rolcreaterole) AS safe_role
\gset
\if :safe_role
GRANT CONNECT ON DATABASE :"db" TO :"role";
GRANT USAGE ON SCHEMA public TO :"role";
GRANT SELECT ON public.stock_levels TO :"role";
\else
\echo Invalid existing role
SELECT 1/0;
\endif
SELECT format('CREATE PUBLICATION %I FOR TABLE public.stock_levels', :'pub')
WHERE NOT EXISTS (SELECT FROM pg_publication WHERE pubname=:'pub')
\gexec
SELECT 1 / (count(*)=1 AND bool_and(schemaname='public' AND tablename='stock_levels'))::int
FROM pg_publication_tables WHERE pubname=:'pub';
SELECT current_setting('wal_level'),current_setting('max_replication_slots'),current_setting('max_wal_senders'),
       has_table_privilege(:'role','public.stock_levels','SELECT');
SELECT slot_name,active,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn) AS retained_bytes FROM pg_replication_slots;
COMMIT;
