#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
APP_ROOT=$(cd -- "$SCRIPT_DIR/.." && pwd)
RUNTIME_ROOT="$APP_ROOT/.runtime"
ENV_FILE="$RUNTIME_ROOT/dashboard.env"

if [[ -f "$ENV_FILE" ]]; then
    set -a
    # shellcheck source=/dev/null
    source "$ENV_FILE"
    set +a
fi

BROKER_PORT=${RUN_OBSERVATORY_BROKER_PORT:-8765}
GRAFANA_PORT=${RUN_OBSERVATORY_GRAFANA_PORT:-3000}
JUPYTER_GRAFANA_PORT=${RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT:-3001}
PROXY_PORT=${RUN_OBSERVATORY_PROXY_PORT:-8080}

process_status() {
    local name=$1
    local pid_file=$2
    if [[ -f "$pid_file" ]] && kill -0 "$(cat "$pid_file")" 2>/dev/null; then
        echo "[status] $name running (PID $(cat "$pid_file"))"
    else
        echo "[status] $name stopped"
    fi
}

process_status "supervisor" "$RUNTIME_ROOT/supervisor.pid"
process_status "PostgreSQL" "$RUNTIME_ROOT/postgresql.pid"
process_status "broker" "$RUNTIME_ROOT/server.pid"
process_status "Grafana" "$RUNTIME_ROOT/grafana.pid"
process_status "Jupyter Grafana" "$RUNTIME_ROOT/grafana-jupyter.pid"
process_status "Caddy" "$RUNTIME_ROOT/caddy.pid"
process_status "public tunnel" "$RUNTIME_ROOT/tunnel.pid"

if response=$(curl --silent --fail \
    "http://127.0.0.1:$BROKER_PORT/healthz"); then
    echo "[status] broker health: $response"
else
    echo "[status] broker health check failed"
fi

if response=$(curl --silent --fail \
    "http://127.0.0.1:$GRAFANA_PORT/api/health"); then
    echo "[status] Grafana health: $response"
else
    echo "[status] Grafana health check failed"
fi

if curl --silent --fail \
    "http://127.0.0.1:$JUPYTER_GRAFANA_PORT/api/health" >/dev/null; then
    echo "[status] Jupyter-prefixed Grafana healthy"
else
    echo "[status] Jupyter-prefixed Grafana health check failed"
fi

if curl --silent --fail \
    "http://127.0.0.1:$PROXY_PORT/api/health" >/dev/null; then
    echo "[status] unified proxy healthy"
else
    echo "[status] unified proxy health check failed"
fi

if [[ -f "$RUNTIME_ROOT/public-url" ]]; then
    echo "[status] public Grafana: $(cat "$RUNTIME_ROOT/public-url")"
else
    echo "[status] public URL unavailable (tunnel may be recovering)"
fi
if [[ -n ${JUPYTER_SERVER_PUBLIC_URL:-} ]]; then
    echo "[status] Jupyter Grafana: ${JUPYTER_SERVER_PUBLIC_URL%/}/proxy/$PROXY_PORT/"
fi
