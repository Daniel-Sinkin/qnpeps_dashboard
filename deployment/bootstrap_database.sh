#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
APP_DIR=$(cd -- "$SCRIPT_DIR/.." && pwd)

if [[ ${EUID} -ne 0 ]]; then
    echo "[database] run this script as root" >&2
    exit 1
fi

runuser --user postgres -- /usr/pgsql-16/bin/psql --set ON_ERROR_STOP=on <<'SQL'
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'observability_writer'
    ) THEN
        CREATE ROLE observability_writer LOGIN;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'observability_reader'
    ) THEN
        CREATE ROLE observability_reader LOGIN;
    END IF;
END
$$;

SELECT 'CREATE DATABASE observability'
WHERE NOT EXISTS (
    SELECT 1 FROM pg_database WHERE datname = 'observability'
)\gexec
SQL

echo "[database] set the broker database password"
runuser --user postgres -- /usr/pgsql-16/bin/psql \
    --command '\password observability_writer'
echo "[database] set the Grafana reader password"
runuser --user postgres -- /usr/pgsql-16/bin/psql \
    --command '\password observability_reader'

runuser --user postgres -- /usr/pgsql-16/bin/psql \
    --dbname observability \
    --file "$APP_DIR/sql/schema.sql"
runuser --user postgres -- /usr/pgsql-16/bin/psql \
    --dbname observability \
    --file "$APP_DIR/sql/grants.sql"

echo "[database] schema and roles are ready"
