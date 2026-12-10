#!/bin/sh
set -eu

psql -X --set=ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" <<'SQL'
\getenv database_name POSTGRES_DB
\getenv reader_user SUPERSET_DB_USER
\getenv reader_password SUPERSET_DB_PASSWORD
SELECT format('CREATE ROLE %I LOGIN', :'reader_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'reader_user')
\gexec
ALTER ROLE :"reader_user" WITH LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE :"database_name" TO :"reader_user";
GRANT USAGE ON SCHEMA public TO :"reader_user";
SQL
