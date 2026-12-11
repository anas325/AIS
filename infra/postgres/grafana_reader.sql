-- Read-only login role for Grafana's Postgres data sources (Gold DB, Serving DB).
-- Anonymous Grafana viewers can send raw SQL through /api/ds/query, so whatever this role can do,
-- any visitor to the public dashboards can do. Keep it to SELECT on the dashboard schemas.
--
-- Run by the one-shot compose service `grafana-db-role` before Grafana starts, as the pipeline
-- user, with psql variables :reader and :reader_password. Idempotent: safe on every `up`, and the
-- password is re-applied so changing GRAFANA_DB_PASSWORD in .env takes effect on the next start.

SELECT format('CREATE ROLE %I LOGIN', :'reader')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'reader')
\gexec

SELECT format(
    'ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS'
    ' CONNECTION LIMIT 20 PASSWORD %L', :'reader', :'reader_password')
\gexec

-- Defaults for every session. A session can SET these back, so they are guard rails against
-- accidents and runaway queries, not the security boundary: the grants below are.
SELECT format('ALTER ROLE %I SET default_transaction_read_only = on', :'reader') \gexec
SELECT format('ALTER ROLE %I SET statement_timeout = %L', :'reader', '15s') \gexec
SELECT format('ALTER ROLE %I SET idle_in_transaction_session_timeout = %L', :'reader', '30s') \gexec
SELECT format('ALTER ROLE %I SET work_mem = %L', :'reader', '16MB') \gexec
SELECT format('ALTER ROLE %I SET temp_file_limit = %L', :'reader', '256MB') \gexec

-- Only the ais database: the airflow metadata DB (connection secrets, Fernet-encrypted) is off limits.
REVOKE CONNECT ON DATABASE airflow FROM PUBLIC;
SELECT format('GRANT CONNECT ON DATABASE ais TO %I', :'reader') \gexec
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE TEMPORARY ON DATABASE ais FROM PUBLIC;

-- serving: written by the streaming job; analytics: gold marts copied in by dbt.
CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS analytics;
SELECT format('GRANT USAGE ON SCHEMA serving, analytics TO %I', :'reader') \gexec
SELECT format('GRANT SELECT ON ALL TABLES IN SCHEMA serving, analytics TO %I', :'reader') \gexec
-- Tables the pipeline user creates later (dbt recreates every mart on each run) get SELECT too.
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA serving, analytics GRANT SELECT ON TABLES TO %I',
              current_user, :'reader') \gexec
