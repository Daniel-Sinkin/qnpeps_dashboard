#!/usr/bin/env bash
set -euo pipefail

APP_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
RUNTIME_ROOT="$APP_ROOT/.runtime"
BIN_ROOT="$RUNTIME_ROOT/bin"
DOWNLOAD_ROOT="$RUNTIME_ROOT/downloads"
DATA_ROOT="$APP_ROOT/var/jupyter"
ENV_FILE="$RUNTIME_ROOT/dashboard.env"
LOCK_FILE="$RUNTIME_ROOT/setup.lock"

GRAFANA_VERSION=13.1.1
GRAFANA_BUILD=29761037902
GRAFANA_ARCHIVE="grafana_${GRAFANA_VERSION}_${GRAFANA_BUILD}_linux_amd64.tar.gz"
GRAFANA_URL="https://dl.grafana.com/grafana/release/${GRAFANA_VERSION}/${GRAFANA_ARCHIVE}"
GRAFANA_SHA256=e47443214da0de041ffb29633d0977ce31ba7c8c569f09974ef5294a8ce32f08
GRAFANA_HOME="$RUNTIME_ROOT/grafana-v${GRAFANA_VERSION}"

CADDY_VERSION=2.11.4
CADDY_ARCHIVE="caddy_${CADDY_VERSION}_linux_amd64.tar.gz"
CADDY_URL="https://github.com/caddyserver/caddy/releases/download/v${CADDY_VERSION}/${CADDY_ARCHIVE}"
CADDY_SHA256=527fbf917c39189a1e3b31d34fa955601680b2d5c8055d2a87b8b9588dec7bb9
CADDY_BIN="$BIN_ROOT/caddy-${CADDY_VERSION}"

CLOUDFLARED_VERSION=2026.7.3
CLOUDFLARED_URL="https://github.com/cloudflare/cloudflared/releases/download/${CLOUDFLARED_VERSION}/cloudflared-linux-amd64"
CLOUDFLARED_SHA256=9d71c677db00134c1bd4144b7783486b654ad281b1ea62b4972098d19f770f17
CLOUDFLARED_BIN="$BIN_ROOT/cloudflared-${CLOUDFLARED_VERSION}"

cd "$APP_ROOT"
umask 077
install -d -m 0700 "$RUNTIME_ROOT" "$BIN_ROOT" "$DOWNLOAD_ROOT" "$DATA_ROOT"

exec 9>"$LOCK_FILE"
if ! flock --nonblock 9; then
    echo "[setup] another setup process is already running" >&2
    exit 1
fi

if [[ $(uname -s) != Linux || $(uname -m) != x86_64 ]]; then
    echo "[setup] this installer currently supports Linux x86_64 only" >&2
    exit 1
fi
if [[ -z ${JUPYTERHUB_SERVICE_PREFIX:-} ]]; then
    echo "[setup] this installer must run inside a JupyterJSC allocation" >&2
    exit 1
fi

python_command=
for candidate in python3.11 python3.12 python3.13; do
    if command -v "$candidate" >/dev/null 2>&1; then
        python_command=$(command -v "$candidate")
        break
    fi
done
if [[ -z "$python_command" ]]; then
    echo "[setup] Python 3.11 or newer is required" >&2
    exit 1
fi

if [[ ! -x "$APP_ROOT/.venv/bin/python" ]]; then
    echo "[setup] creating Python environment"
    "$python_command" -m venv "$APP_ROOT/.venv"
fi
echo "[setup] installing Python dependencies"
"$APP_ROOT/.venv/bin/python" -m pip install \
    --disable-pip-version-check \
    --quiet \
    --requirement "$APP_ROOT/requirements.txt"

download_verified() {
    local url=$1
    local sha256=$2
    local destination=$3
    local temporary="${destination}.download.$$"

    if [[ -f "$destination" ]] &&
        printf '%s  %s\n' "$sha256" "$destination" |
            sha256sum --check --status; then
        return
    fi

    echo "[setup] downloading $(basename "$destination")"
    curl \
        --fail \
        --location \
        --retry 4 \
        --retry-all-errors \
        --silent \
        --show-error \
        --output "$temporary" \
        "$url"
    if ! printf '%s  %s\n' "$sha256" "$temporary" |
        sha256sum --check --status; then
        echo "[setup] checksum failed for $url" >&2
        exit 1
    fi
    mv -f -- "$temporary" "$destination"
}

download_verified \
    "$CLOUDFLARED_URL" \
    "$CLOUDFLARED_SHA256" \
    "$CLOUDFLARED_BIN"
chmod 0755 "$CLOUDFLARED_BIN"

if [[ ! -x "$CADDY_BIN" ]]; then
    caddy_archive="$DOWNLOAD_ROOT/$CADDY_ARCHIVE"
    download_verified "$CADDY_URL" "$CADDY_SHA256" "$caddy_archive"
    tar --extract --gzip --file "$caddy_archive" --directory "$BIN_ROOT" caddy
    mv -f -- "$BIN_ROOT/caddy" "$CADDY_BIN"
    chmod 0755 "$CADDY_BIN"
fi

if [[ ! -x "$GRAFANA_HOME/bin/grafana" ]]; then
    grafana_archive="$DOWNLOAD_ROOT/$GRAFANA_ARCHIVE"
    download_verified "$GRAFANA_URL" "$GRAFANA_SHA256" "$grafana_archive"
    grafana_extract="$RUNTIME_ROOT/grafana-extract.$$"
    install -d -m 0700 "$grafana_extract"
    tar \
        --extract \
        --gzip \
        --file "$grafana_archive" \
        --directory "$grafana_extract"
    grafana_archive_root=$(
        tar --list --gzip --file "$grafana_archive" |
            awk -F/ 'NF && !found {print $1; found=1}'
    )
    if [[ ! -x "$grafana_extract/$grafana_archive_root/bin/grafana" ]]; then
        echo "[setup] Grafana archive has an unexpected layout" >&2
        exit 1
    fi
    if [[ -e "$GRAFANA_HOME" ]]; then
        mv -- "$GRAFANA_HOME" \
            "$GRAFANA_HOME.incomplete.$(date --utc +%Y%m%dT%H%M%SZ)"
    fi
    mv -- "$grafana_extract/$grafana_archive_root" "$GRAFANA_HOME"
    rmdir "$grafana_extract"
fi

if ! type module >/dev/null 2>&1; then
    if [[ -f /usr/share/lmod/lmod/init/bash ]]; then
        # shellcheck source=/dev/null
        source /usr/share/lmod/lmod/init/bash
    else
        echo "[setup] the JSC module command is unavailable" >&2
        exit 1
    fi
fi

postgres_major=
if [[ -f "$DATA_ROOT/postgresql/data/PG_VERSION" ]]; then
    postgres_major=$(<"$DATA_ROOT/postgresql/data/PG_VERSION")
fi
case "$postgres_major" in
    "")
        postgres_module=PostgreSQL/17.5
        ;;
    17)
        postgres_module=PostgreSQL/17.5
        ;;
    16)
        postgres_module=PostgreSQL/16.4
        ;;
    15)
        postgres_module=PostgreSQL/15.4
        ;;
    *)
        echo "[setup] unsupported PostgreSQL data version $postgres_major" >&2
        exit 1
        ;;
esac
echo "[setup] loading $postgres_module"
POSTGRES_BIN_DIR=$(
    module load "$postgres_module" >/dev/null
    dirname -- "$(command -v postgres)"
)

existing_ingest_token=
existing_control_token=
existing_writer_password=
existing_reader_password=
existing_admin_password=
existing_secret_key=
if [[ -f "$ENV_FILE" ]]; then
    set +u
    # shellcheck source=/dev/null
    source "$ENV_FILE"
    set -u
    existing_ingest_token=${OBSERVABILITY_INGEST_TOKEN:-}
    existing_control_token=${OBSERVABILITY_CONTROL_TOKEN:-}
    existing_writer_password=${OBSERVABILITY_WRITER_DB_PASSWORD:-}
    existing_reader_password=${OBSERVABILITY_GRAFANA_DB_PASSWORD:-}
    existing_admin_password=${GF_SECURITY_ADMIN_PASSWORD:-}
    existing_secret_key=${GF_SECURITY_SECRET_KEY:-}
fi

random_hex() {
    openssl rand -hex "$1"
}

OBSERVABILITY_INGEST_TOKEN=${existing_ingest_token:-$(random_hex 32)}
OBSERVABILITY_CONTROL_TOKEN=${existing_control_token:-$(random_hex 32)}
OBSERVABILITY_WRITER_DB_PASSWORD=${existing_writer_password:-$(random_hex 24)}
OBSERVABILITY_GRAFANA_DB_PASSWORD=${existing_reader_password:-$(random_hex 24)}
GF_SECURITY_ADMIN_PASSWORD=${existing_admin_password:-$(random_hex 24)}
GF_SECURITY_SECRET_KEY=${existing_secret_key:-$(random_hex 32)}

OBSERVABILITY_POSTGRES_PORT=55432
RUN_OBSERVATORY_BROKER_PORT=8765
RUN_OBSERVATORY_GRAFANA_PORT=3000
RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT=3001
RUN_OBSERVATORY_PROXY_PORT=8080
OBSERVABILITY_POSTGRES_DATA_DIR="$DATA_ROOT/postgresql/data"
OBSERVABILITY_POSTGRES_SOCKET_DIR="$RUNTIME_ROOT/postgresql-socket"
OBSERVABILITY_DATABASE_URL="postgresql://observability_writer:${OBSERVABILITY_WRITER_DB_PASSWORD}@127.0.0.1:${OBSERVABILITY_POSTGRES_PORT}/observability"
OBSERVABILITY_DASHBOARD_PATH="$APP_ROOT/grafana/dashboards"

environment_tmp="$ENV_FILE.new.$$"
{
    printf 'OBSERVABILITY_INGEST_TOKEN=%q\n' "$OBSERVABILITY_INGEST_TOKEN"
    printf 'OBSERVABILITY_CONTROL_TOKEN=%q\n' "$OBSERVABILITY_CONTROL_TOKEN"
    printf 'OBSERVABILITY_WRITER_DB_PASSWORD=%q\n' \
        "$OBSERVABILITY_WRITER_DB_PASSWORD"
    printf 'OBSERVABILITY_GRAFANA_DB_PASSWORD=%q\n' \
        "$OBSERVABILITY_GRAFANA_DB_PASSWORD"
    printf 'OBSERVABILITY_DATABASE_URL=%q\n' "$OBSERVABILITY_DATABASE_URL"
    printf 'OBSERVABILITY_TRUSTED_PROXY_HEADER=%q\n' X-Observability-User
    printf 'OBSERVABILITY_POSTGRES_PORT=%q\n' "$OBSERVABILITY_POSTGRES_PORT"
    printf 'OBSERVABILITY_POSTGRES_BIN_DIR=%q\n' "$POSTGRES_BIN_DIR"
    printf 'OBSERVABILITY_POSTGRES_DATA_DIR=%q\n' \
        "$OBSERVABILITY_POSTGRES_DATA_DIR"
    printf 'OBSERVABILITY_POSTGRES_SOCKET_DIR=%q\n' \
        "$OBSERVABILITY_POSTGRES_SOCKET_DIR"
    printf 'OBSERVABILITY_DASHBOARD_PATH=%q\n' "$OBSERVABILITY_DASHBOARD_PATH"
    printf 'RUN_OBSERVATORY_BROKER_PORT=%q\n' "$RUN_OBSERVATORY_BROKER_PORT"
    printf 'RUN_OBSERVATORY_GRAFANA_PORT=%q\n' "$RUN_OBSERVATORY_GRAFANA_PORT"
    printf 'RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT=%q\n' \
        "$RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT"
    printf 'RUN_OBSERVATORY_PROXY_PORT=%q\n' "$RUN_OBSERVATORY_PROXY_PORT"
    printf 'RUN_OBSERVATORY_DATA_ROOT=%q\n' "$DATA_ROOT"
    printf 'RUN_OBSERVATORY_CADDY_BIN=%q\n' "$CADDY_BIN"
    printf 'RUN_OBSERVATORY_CLOUDFLARED_BIN=%q\n' "$CLOUDFLARED_BIN"
    printf 'RUN_OBSERVATORY_GRAFANA_HOME=%q\n' "$GRAFANA_HOME"
    printf 'GF_SECURITY_ADMIN_PASSWORD=%q\n' "$GF_SECURITY_ADMIN_PASSWORD"
    printf 'GF_SECURITY_SECRET_KEY=%q\n' "$GF_SECURITY_SECRET_KEY"
} >"$environment_tmp"
chmod 0600 "$environment_tmp"
mv -f -- "$environment_tmp" "$ENV_FILE"

echo "[setup] generating Grafana dashboards"
"$APP_ROOT/.venv/bin/python" "$APP_ROOT/grafana/generate_dashboards.py"

echo "[setup] validating Caddy routing"
set -a
# shellcheck source=/dev/null
source "$ENV_FILE"
set +a
"$CADDY_BIN" validate \
    --config "$APP_ROOT/deployment/Caddyfile" \
    --adapter caddyfile >/dev/null

echo "[setup] stopping the previous service, if present"
"$APP_ROOT/deployment/jupyter_stop.sh"
"$APP_ROOT/deployment/jupyter_database_setup.sh"

echo "[setup] running regression tests"
"$APP_ROOT/.venv/bin/python" -m unittest discover -s . -p '*_test.py'

"$APP_ROOT/deployment/jupyter_start.sh"
echo "[setup] complete"
