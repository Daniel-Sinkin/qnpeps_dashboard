#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
APP_ROOT=$(cd -- "$SCRIPT_DIR/.." && pwd)
RUNTIME_ROOT="$APP_ROOT/.runtime"

stop_process() {
    local name=$1
    local pid_file=$2
    if [[ ! -f "$pid_file" ]]; then
        echo "[stop] $name is not running"
        return
    fi
    local pid
    pid=$(cat "$pid_file")
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid"
        for _attempt in {1..100}; do
            if ! kill -0 "$pid" 2>/dev/null; then
                break
            fi
            sleep 0.1
        done
    fi
    rm -f "$pid_file"
    echo "[stop] $name stopped"
}

stop_process "supervisor" "$RUNTIME_ROOT/supervisor.pid"
stop_process "public tunnel" "$RUNTIME_ROOT/tunnel.pid"
stop_process "Caddy" "$RUNTIME_ROOT/caddy.pid"
stop_process "Jupyter Grafana" "$RUNTIME_ROOT/grafana-jupyter.pid"
stop_process "Grafana" "$RUNTIME_ROOT/grafana.pid"
stop_process "broker" "$RUNTIME_ROOT/server.pid"
stop_process "PostgreSQL" "$RUNTIME_ROOT/postgresql.pid"
rm -f "$RUNTIME_ROOT/public-url"
