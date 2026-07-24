#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
APP_ROOT=$(cd -- "$SCRIPT_DIR/.." && pwd)
RUNTIME_ROOT="$APP_ROOT/.runtime"
ENV_FILE="$RUNTIME_ROOT/dashboard.env"
DATABASE_LOG="$RUNTIME_ROOT/postgresql-bootstrap.log"
LEGACY_STATE_FILE="$APP_ROOT/var/jupyter/state.jsonl"

if [[ ! -f "$ENV_FILE" ]]; then
    echo "[database] missing $ENV_FILE" >&2
    exit 1
fi

set -a
# shellcheck source=/dev/null
source "$ENV_FILE"
set +a

install -d -m 0700 \
    "$OBSERVABILITY_POSTGRES_DATA_DIR" \
    "$OBSERVABILITY_POSTGRES_SOCKET_DIR"

if [[ ! -f "$OBSERVABILITY_POSTGRES_DATA_DIR/PG_VERSION" ]]; then
    echo "[database] initializing PostgreSQL data directory"
    "$OBSERVABILITY_POSTGRES_BIN_DIR/initdb" \
        --auth-host=scram-sha-256 \
        --auth-local=trust \
        --encoding=UTF8 \
        --no-locale \
        --pgdata="$OBSERVABILITY_POSTGRES_DATA_DIR"
fi

: >"$DATABASE_LOG"
postgres_pid=
stop_postgres() {
    trap - EXIT
    if [[ -n "$postgres_pid" ]] && kill -0 "$postgres_pid" 2>/dev/null; then
        kill "$postgres_pid" 2>/dev/null || true
    fi
    wait "$postgres_pid" 2>/dev/null || true
}
terminate() {
    exit 1
}
trap stop_postgres EXIT
trap terminate INT TERM

"$OBSERVABILITY_POSTGRES_BIN_DIR/postgres" \
    -D "$OBSERVABILITY_POSTGRES_DATA_DIR" \
    -h 127.0.0.1 \
    -p "$OBSERVABILITY_POSTGRES_PORT" \
    -k "$OBSERVABILITY_POSTGRES_SOCKET_DIR" \
    -c max_connections=20 \
    -c shared_buffers=64MB \
    -c work_mem=2MB \
    -c maintenance_work_mem=32MB \
    -c password_encryption=scram-sha-256 \
    >"$DATABASE_LOG" 2>&1 &
postgres_pid=$!

for _attempt in {1..200}; do
    if "$OBSERVABILITY_POSTGRES_BIN_DIR/pg_isready" \
        --quiet \
        --host="$OBSERVABILITY_POSTGRES_SOCKET_DIR" \
        --port="$OBSERVABILITY_POSTGRES_PORT"; then
        break
    fi
    if ! kill -0 "$postgres_pid" 2>/dev/null; then
        echo "[database] PostgreSQL stopped during initialization" >&2
        tail -n 40 "$DATABASE_LOG" >&2
        exit 1
    fi
    sleep 0.1
done
"$OBSERVABILITY_POSTGRES_BIN_DIR/pg_isready" \
    --quiet \
    --host="$OBSERVABILITY_POSTGRES_SOCKET_DIR" \
    --port="$OBSERVABILITY_POSTGRES_PORT"

psql=(
    "$OBSERVABILITY_POSTGRES_BIN_DIR/psql"
    --host="$OBSERVABILITY_POSTGRES_SOCKET_DIR"
    --port="$OBSERVABILITY_POSTGRES_PORT"
    --set=ON_ERROR_STOP=on
)

"${psql[@]}" \
    --dbname=postgres \
    --set=writer_password="$OBSERVABILITY_WRITER_DB_PASSWORD" \
    --set=reader_password="$OBSERVABILITY_GRAFANA_DB_PASSWORD" <<'SQL'
SELECT 'CREATE ROLE observability_writer LOGIN'
WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = 'observability_writer'
)\gexec
SELECT 'CREATE ROLE observability_reader LOGIN'
WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = 'observability_reader'
)\gexec

ALTER ROLE observability_writer
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION
    PASSWORD :'writer_password';
ALTER ROLE observability_reader
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION
    PASSWORD :'reader_password';

SELECT 'CREATE DATABASE observability'
WHERE NOT EXISTS (
    SELECT 1 FROM pg_database WHERE datname = 'observability'
)\gexec

GRANT CONNECT ON DATABASE observability
    TO observability_writer, observability_reader;
SQL

"${psql[@]}" \
    --dbname=observability \
    --file="$APP_ROOT/sql/schema.sql"
"${psql[@]}" \
    --dbname=observability \
    --file="$APP_ROOT/sql/grants.sql"

if [[ -f "$LEGACY_STATE_FILE" ]]; then
    "$APP_ROOT/.venv/bin/python" \
        "$SCRIPT_DIR/migrate_jsonl_to_postgres.py" \
        --database-url="$OBSERVABILITY_DATABASE_URL" \
        --state-file="$LEGACY_STATE_FILE" \
        --max-runs=4
fi

echo "[database] PostgreSQL schema and roles are ready"
