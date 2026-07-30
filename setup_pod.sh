#!/usr/bin/env bash
set -euo pipefail

APP_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
RUNTIME_ROOT="$APP_ROOT/.runtime"
BIN_ROOT="$RUNTIME_ROOT/bin"
DOWNLOAD_ROOT="$RUNTIME_ROOT/downloads"
DATA_ROOT="$APP_ROOT/var/pod"
ENV_FILE="$RUNTIME_ROOT/dashboard.env"
LOCK_FILE="$RUNTIME_ROOT/setup-pod.lock"
PUBLIC_URL_FILE="$RUNTIME_ROOT/public-url"
SUPERVISOR_PID_FILE="$RUNTIME_ROOT/supervisor.pid"
SUPERVISOR_CONSOLE_LOG="$RUNTIME_ROOT/supervisor-console.log"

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

PYTHON_RELEASE=20260728
PYTHON_VERSION=3.13.14
PYTHON_ARCHIVE="cpython-${PYTHON_VERSION}+${PYTHON_RELEASE}-x86_64-unknown-linux-gnu-install_only.tar.gz"
PYTHON_URL="https://github.com/astral-sh/python-build-standalone/releases/download/${PYTHON_RELEASE}/${PYTHON_ARCHIVE//+/%2B}"
PYTHON_SHA256=ad6966bfa717f2da83c55eb9e0412bca4039f5501f2c7b42b43079a6052321fd
PYTHON_HOME="$RUNTIME_ROOT/cpython-${PYTHON_VERSION}"

POSTGRES_VERSION=17.10.0
POSTGRES_ARCHIVE="postgresql-${POSTGRES_VERSION}-x86_64-unknown-linux-gnu.tar.gz"
POSTGRES_URL="https://github.com/theseus-rs/postgresql-binaries/releases/download/${POSTGRES_VERSION}/${POSTGRES_ARCHIVE}"
POSTGRES_SHA256=333937dac26a33d367810b0db20892bbca6cf244f670e26f54f3e0b57dcb50b6
POSTGRES_HOME="$RUNTIME_ROOT/postgresql-${POSTGRES_VERSION}"

SERVICE_USER=${OBSERVATORY_SERVICE_USER:-observatory}
RUNTIME_PACKAGES=(
    ca-certificates
    curl
    libkrb5-3
    liblz4-1
    liblzma5
    libssl3
    libxml2
    libzstd1
    zlib1g
)

if [[ $(uname -s) != Linux || $(uname -m) != x86_64 ]]; then
    echo "[pod] this installer supports Linux x86_64 only" >&2
    exit 1
fi

if [[ ${OBSERVATORY_PRIVILEGE_DROPPED:-} != 1 && $(id -u) -eq 0 ]]; then
    echo "[pod] running as root; PostgreSQL refuses to run as root"
    if command -v apt-get >/dev/null 2>&1; then
        echo "[pod] installing PostgreSQL runtime libraries"
        export DEBIAN_FRONTEND=noninteractive
        apt-get update -qq || echo "[pod] apt-get update failed; continuing"
        apt-get install -y -qq "${RUNTIME_PACKAGES[@]}" ||
            echo "[pod] apt-get install failed; continuing to the library preflight"
    else
        echo "[pod] apt-get is unavailable; relying on preinstalled libraries"
    fi
    if ! id -u "$SERVICE_USER" >/dev/null 2>&1; then
        echo "[pod] creating service account $SERVICE_USER"
        if ! command -v useradd >/dev/null 2>&1; then
            echo "[pod] useradd is unavailable; cannot create $SERVICE_USER" >&2
            exit 1
        fi
        useradd --create-home --shell /bin/bash "$SERVICE_USER"
    fi
    service_home=$(getent passwd "$SERVICE_USER" | cut -d: -f6)
    if [[ -z "$service_home" ]]; then
        echo "[pod] cannot resolve the home directory of $SERVICE_USER" >&2
        exit 1
    fi
    install -d -m 0755 "$service_home"
    chown -R "$SERVICE_USER":"$SERVICE_USER" "$service_home" "$APP_ROOT"
    echo "[pod] $APP_ROOT is now owned by $SERVICE_USER"
    echo "[pod] re-executing as $SERVICE_USER"
    if command -v setpriv >/dev/null 2>&1; then
        exec setpriv \
            --reuid="$SERVICE_USER" \
            --regid="$SERVICE_USER" \
            --init-groups \
            env \
            OBSERVATORY_PRIVILEGE_DROPPED=1 \
            HOME="$service_home" \
            "$APP_ROOT/setup_pod.sh" "$@"
    fi
    service_command="OBSERVATORY_PRIVILEGE_DROPPED=1"
    service_command+=" HOME=$(printf '%q' "$service_home")"
    service_command+=" $(printf '%q' "$APP_ROOT/setup_pod.sh")"
    exec su "$SERVICE_USER" -s /bin/bash -c "$service_command"
fi

if [[ $(id -u) -eq 0 ]]; then
    echo "[pod] refusing to continue as root" >&2
    exit 1
fi

umask 077
install -d -m 0700 "$RUNTIME_ROOT" "$BIN_ROOT" "$DOWNLOAD_ROOT" "$DATA_ROOT"

exec 9>"$LOCK_FILE"
if ! flock --nonblock 9; then
    echo "[pod] another setup process is already running" >&2
    exit 1
fi

for tool in curl tar sha256sum openssl flock setsid; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "[pod] required tool $tool is missing" >&2
        exit 1
    fi
done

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

    echo "[pod] downloading $(basename "$destination")"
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
        echo "[pod] checksum failed for $url" >&2
        rm -f -- "$temporary"
        exit 1
    fi
    mv -f -- "$temporary" "$destination"
}

extract_single_root() {
    local archive=$1
    local target=$2
    local probe=$3
    local staging="$target.extract.$$"
    local archive_root

    install -d -m 0700 "$staging"
    tar --extract --gzip --file "$archive" --directory "$staging"
    archive_root=$(
        tar --list --gzip --file "$archive" |
            awk -F/ 'NF && !found {print $1; found=1}'
    )
    if [[ ! -x "$staging/$archive_root/$probe" ]]; then
        echo "[pod] $(basename "$archive") has an unexpected layout" >&2
        rm -rf -- "$staging"
        exit 1
    fi
    if [[ -e "$target" ]]; then
        mv -- "$target" "$target.incomplete.$(date --utc +%Y%m%dT%H%M%SZ)"
    fi
    mv -- "$staging/$archive_root" "$target"
    rmdir "$staging"
}

download_verified "$CLOUDFLARED_URL" "$CLOUDFLARED_SHA256" "$CLOUDFLARED_BIN"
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
    extract_single_root "$grafana_archive" "$GRAFANA_HOME" bin/grafana
fi

if [[ ! -x "$PYTHON_HOME/bin/python3" ]]; then
    python_archive="$DOWNLOAD_ROOT/$PYTHON_ARCHIVE"
    download_verified "$PYTHON_URL" "$PYTHON_SHA256" "$python_archive"
    extract_single_root "$python_archive" "$PYTHON_HOME" bin/python3
fi

if [[ ! -x "$POSTGRES_HOME/bin/initdb" ]]; then
    postgres_archive="$DOWNLOAD_ROOT/$POSTGRES_ARCHIVE"
    download_verified "$POSTGRES_URL" "$POSTGRES_SHA256" "$postgres_archive"
    extract_single_root "$postgres_archive" "$POSTGRES_HOME" bin/initdb
fi

POSTGRES_BIN_DIR="$POSTGRES_HOME/bin"

echo "[pod] verifying the PostgreSQL binaries resolve their libraries"
if ! "$POSTGRES_BIN_DIR/initdb" --version >/dev/null 2>&1; then
    echo "[pod] the bundled PostgreSQL cannot start; unresolved libraries:" >&2
    ldd "$POSTGRES_BIN_DIR/postgres" 2>/dev/null |
        awk '/not found/ {print "  " $1}' >&2
    echo "[pod] install those libraries and rerun this script" >&2
    exit 1
fi

echo "[pod] verifying the bundled Python starts in a clean environment"
if ! env -i "$PYTHON_HOME/bin/python3" -c 'import ssl, sqlite3' >/dev/null 2>&1; then
    echo "[pod] the bundled Python cannot import ssl or sqlite3" >&2
    exit 1
fi

if [[ ! -x "$APP_ROOT/.venv/bin/python" ]]; then
    echo "[pod] creating the Python environment"
    rm -rf -- "$APP_ROOT/.venv"
    "$PYTHON_HOME/bin/python3" -m venv "$APP_ROOT/.venv"
fi

echo "[pod] installing Python dependencies"
"$APP_ROOT/.venv/bin/python" -m pip install \
    --disable-pip-version-check \
    --quiet \
    --requirement "$APP_ROOT/requirements.txt"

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

OBSERVABILITY_POSTGRES_PORT=${OBSERVABILITY_POSTGRES_PORT:-55432}
RUN_OBSERVATORY_BROKER_PORT=${RUN_OBSERVATORY_BROKER_PORT:-8765}
RUN_OBSERVATORY_GRAFANA_PORT=${RUN_OBSERVATORY_GRAFANA_PORT:-3000}
RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT=${RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT:-3001}
RUN_OBSERVATORY_PROXY_PORT=${RUN_OBSERVATORY_PROXY_PORT:-8080}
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
    printf 'JUPYTER_SERVER_PUBLIC_URL=%q\n' \
        "http://127.0.0.1:${RUN_OBSERVATORY_PROXY_PORT}"
    printf 'GF_SECURITY_ADMIN_PASSWORD=%q\n' "$GF_SECURITY_ADMIN_PASSWORD"
    printf 'GF_SECURITY_SECRET_KEY=%q\n' "$GF_SECURITY_SECRET_KEY"
} >"$environment_tmp"
chmod 0600 "$environment_tmp"
mv -f -- "$environment_tmp" "$ENV_FILE"

echo "[pod] generating Grafana dashboards"
"$APP_ROOT/.venv/bin/python" "$APP_ROOT/grafana/generate_dashboards.py"

echo "[pod] validating Caddy routing"
set -a
# shellcheck source=/dev/null
source "$ENV_FILE"
set +a
"$CADDY_BIN" validate \
    --config "$APP_ROOT/deployment/Caddyfile" \
    --adapter caddyfile >/dev/null

echo "[pod] stopping the previous service, if present"
"$APP_ROOT/deployment/jupyter_stop.sh"
"$APP_ROOT/deployment/jupyter_database_setup.sh"

echo "[pod] running regression tests"
"$APP_ROOT/.venv/bin/python" -m unittest discover -s "$APP_ROOT" -p '*_test.py'

echo "[pod] starting the supervised stack"
rm -f \
    "$SUPERVISOR_PID_FILE" \
    "$RUNTIME_ROOT/postgresql.pid" \
    "$RUNTIME_ROOT/server.pid" \
    "$RUNTIME_ROOT/grafana.pid" \
    "$RUNTIME_ROOT/grafana-jupyter.pid" \
    "$RUNTIME_ROOT/caddy.pid" \
    "$RUNTIME_ROOT/tunnel.pid" \
    "$PUBLIC_URL_FILE"
setsid nohup "$APP_ROOT/deployment/jupyter_supervise.sh" \
    </dev/null >"$SUPERVISOR_CONSOLE_LOG" 2>&1 &
disown || true

for _attempt in {1..600}; do
    if curl --silent --fail \
        "http://127.0.0.1:$RUN_OBSERVATORY_BROKER_PORT/healthz" >/dev/null &&
        curl --silent --fail \
            "http://127.0.0.1:$RUN_OBSERVATORY_GRAFANA_PORT/api/health" \
            >/dev/null &&
        curl --silent --fail \
            "http://127.0.0.1:$RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT/api/health" \
            >/dev/null &&
        curl --silent --fail \
            "http://127.0.0.1:$RUN_OBSERVATORY_PROXY_PORT/api/health" >/dev/null
    then
        break
    fi
    if [[ -f "$SUPERVISOR_PID_FILE" ]] &&
        ! kill -0 "$(cat "$SUPERVISOR_PID_FILE")" 2>/dev/null; then
        echo "[pod] the supervisor stopped during startup" >&2
        tail -n 40 "$SUPERVISOR_CONSOLE_LOG" >&2
        exit 1
    fi
    sleep 0.2
done

curl --silent --fail \
    "http://127.0.0.1:$RUN_OBSERVATORY_PROXY_PORT/api/health" >/dev/null
curl --silent --fail \
    "http://127.0.0.1:$RUN_OBSERVATORY_PROXY_PORT/healthz" >/dev/null
echo "[pod] PostgreSQL, broker, Grafana, and Caddy are running"

for _attempt in {1..600}; do
    if [[ -s "$PUBLIC_URL_FILE" ]]; then
        break
    fi
    sleep 0.2
done

tunnel_blocked_message() {
    echo "[pod] a Quick Tunnel carries traffic over outbound port 7844, and" >&2
    echo "[pod] this host cannot reach the Cloudflare edge on it. cloudflared" >&2
    echo "[pod] still registers a hostname over port 443, so the URL above" >&2
    echo "[pod] looks valid while every request to it fails, reporting HTTP" >&2
    echo "[pod] 530 from the Cloudflare edge or no response at all." >&2
    echo "[pod] The CONNECTIVITY PRE-CHECKS block in" >&2
    echo "[pod] $RUNTIME_ROOT/tunnel.log confirms this." >&2
    echo "[pod] The local URL below still works." >&2
}

echo
if [[ -s "$PUBLIC_URL_FILE" ]]; then
    public_url=$(cat "$PUBLIC_URL_FILE")
    echo "[pod] verifying the public tunnel actually carries traffic"
    tunnel_status=$(
        curl \
            --silent \
            --output /dev/null \
            --max-time 30 \
            --write-out '%{http_code}' \
            "${public_url%/}/api/health" || true
    )
    echo
    echo "[pod] public Grafana:  $public_url"
    if [[ "$tunnel_status" == 200 ]]; then
        echo "[pod] tunnel check:    reachable (HTTP $tunnel_status)"
        echo "[pod] ingest endpoint: ${public_url%/}/api/v1/events"
        echo "[pod] ingest token:    $OBSERVABILITY_INGEST_TOKEN"
        echo
        echo "[pod] push two hours of synthetic iterations with:"
        echo "  DASHBOARD_URL=$public_url \\"
        echo "  DASHBOARD_TOKEN=$OBSERVABILITY_INGEST_TOKEN \\"
        echo "  $APP_ROOT/.venv/bin/python $APP_ROOT/public_demo.py \\"
        echo "    --duration 7200 --interval 5"
    else
        echo "[pod] tunnel check:    UNREACHABLE (HTTP ${tunnel_status:-none})"
        tunnel_blocked_message
    fi
else
    echo "[pod] the public tunnel URL never appeared" >&2
    tunnel_blocked_message
fi
echo
echo "[pod] local Grafana:   http://127.0.0.1:$RUN_OBSERVATORY_PROXY_PORT/"
echo "[pod] secrets:         $ENV_FILE"
echo "[pod] status:          $APP_ROOT/deployment/jupyter_status.sh"
echo "[pod] stop:            $APP_ROOT/deployment/jupyter_stop.sh"
echo "[pod] complete"
