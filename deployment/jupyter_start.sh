#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
APP_ROOT=$(cd -- "$SCRIPT_DIR/.." && pwd)
RUNTIME_ROOT="$APP_ROOT/.runtime"
ENV_FILE="$RUNTIME_ROOT/dashboard.env"
SUPERVISOR_PID_FILE="$RUNTIME_ROOT/supervisor.pid"
PUBLIC_URL_FILE="$RUNTIME_ROOT/public-url"

if [[ ! -x "$APP_ROOT/.venv/bin/python" || ! -f "$ENV_FILE" ]]; then
    echo "[start] run ./setup.sh first" >&2
    exit 1
fi

set -a
# shellcheck source=/dev/null
source "$ENV_FILE"
set +a

BROKER_PORT=${RUN_OBSERVATORY_BROKER_PORT:-8765}
GRAFANA_PORT=${RUN_OBSERVATORY_GRAFANA_PORT:-3000}
JUPYTER_GRAFANA_PORT=${RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT:-3001}
PROXY_PORT=${RUN_OBSERVATORY_PROXY_PORT:-8080}

required_executables=(
    "$OBSERVABILITY_POSTGRES_BIN_DIR/postgres"
    "$RUN_OBSERVATORY_GRAFANA_HOME/bin/grafana"
    "$RUN_OBSERVATORY_CADDY_BIN"
    "$RUN_OBSERVATORY_CLOUDFLARED_BIN"
)
for executable in "${required_executables[@]}"; do
    if [[ ! -x "$executable" ]]; then
        echo "[start] missing executable $executable; run ./setup.sh" >&2
        exit 1
    fi
done

supervisor_running=false
if [[ -f "$SUPERVISOR_PID_FILE" ]] &&
    kill -0 "$(cat "$SUPERVISOR_PID_FILE")" 2>/dev/null; then
    supervisor_running=true
fi

if [[ "$supervisor_running" == false ]]; then
    rm -f \
        "$SUPERVISOR_PID_FILE" \
        "$RUNTIME_ROOT/postgresql.pid" \
        "$RUNTIME_ROOT/server.pid" \
        "$RUNTIME_ROOT/grafana.pid" \
        "$RUNTIME_ROOT/grafana-jupyter.pid" \
        "$RUNTIME_ROOT/caddy.pid" \
        "$RUNTIME_ROOT/tunnel.pid" \
        "$PUBLIC_URL_FILE"
    "$APP_ROOT/.venv/bin/python" \
        "$SCRIPT_DIR/jupyter_terminal_launcher.py"
fi

for _attempt in {1..400}; do
    if curl --silent --fail \
        "http://127.0.0.1:$BROKER_PORT/healthz" >/dev/null &&
        curl --silent --fail \
            "http://127.0.0.1:$GRAFANA_PORT/api/health" >/dev/null &&
        curl --silent --fail \
            "http://127.0.0.1:$JUPYTER_GRAFANA_PORT/api/health" >/dev/null &&
        curl --silent --fail \
            "http://127.0.0.1:$PROXY_PORT/api/health" >/dev/null; then
        break
    fi
    if [[ -f "$SUPERVISOR_PID_FILE" ]] &&
        ! kill -0 "$(cat "$SUPERVISOR_PID_FILE")" 2>/dev/null; then
        echo "[start] supervisor stopped during startup" >&2
        exit 1
    fi
    sleep 0.1
done

curl --silent --fail "http://127.0.0.1:$BROKER_PORT/healthz" >/dev/null
curl --silent --fail "http://127.0.0.1:$GRAFANA_PORT/api/health" >/dev/null
curl --silent --fail \
    "http://127.0.0.1:$JUPYTER_GRAFANA_PORT/api/health" >/dev/null
curl --silent --fail "http://127.0.0.1:$PROXY_PORT/api/health" >/dev/null
echo "[start] PostgreSQL, broker, Grafana, and Caddy are running"

for _attempt in {1..200}; do
    if [[ -s "$PUBLIC_URL_FILE" ]]; then
        break
    fi
    sleep 0.2
done

if [[ -f "$PUBLIC_URL_FILE" ]]; then
    echo "[start] public Grafana: $(cat "$PUBLIC_URL_FILE")"
else
    echo "[start] public tunnel URL is not ready; inspect $RUNTIME_ROOT/tunnel.log"
fi
if [[ -n ${JUPYTER_SERVER_PUBLIC_URL:-} ]]; then
    echo "[start] Jupyter Grafana: ${JUPYTER_SERVER_PUBLIC_URL%/}/proxy/$PROXY_PORT/"
fi
echo "[start] provider URL: use the public base URL shown above"
echo "[start] status: $SCRIPT_DIR/jupyter_status.sh"
