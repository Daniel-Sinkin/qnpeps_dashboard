#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
APP_ROOT=$(cd -- "$SCRIPT_DIR/.." && pwd)
RUNTIME_ROOT="$APP_ROOT/.runtime"
ENV_FILE="$RUNTIME_ROOT/dashboard.env"

set -a
# shellcheck source=/dev/null
source "$ENV_FILE"
set +a

DATA_ROOT=${RUN_OBSERVATORY_DATA_ROOT:-"$APP_ROOT/var/jupyter"}
BROKER_PORT=${RUN_OBSERVATORY_BROKER_PORT:-8765}
GRAFANA_PORT=${RUN_OBSERVATORY_GRAFANA_PORT:-3000}
JUPYTER_GRAFANA_PORT=${RUN_OBSERVATORY_JUPYTER_GRAFANA_PORT:-3001}
PROXY_PORT=${RUN_OBSERVATORY_PROXY_PORT:-8080}

SUPERVISOR_PID_FILE="$RUNTIME_ROOT/supervisor.pid"
POSTGRES_PID_FILE="$RUNTIME_ROOT/postgresql.pid"
BROKER_PID_FILE="$RUNTIME_ROOT/server.pid"
GRAFANA_PID_FILE="$RUNTIME_ROOT/grafana.pid"
JUPYTER_GRAFANA_PID_FILE="$RUNTIME_ROOT/grafana-jupyter.pid"
CADDY_PID_FILE="$RUNTIME_ROOT/caddy.pid"
TUNNEL_PID_FILE="$RUNTIME_ROOT/tunnel.pid"
PUBLIC_URL_FILE="$RUNTIME_ROOT/public-url"

POSTGRES_LOG="$RUNTIME_ROOT/postgresql.log"
BROKER_LOG="$RUNTIME_ROOT/server.log"
GRAFANA_LOG="$RUNTIME_ROOT/grafana.log"
JUPYTER_GRAFANA_LOG="$RUNTIME_ROOT/grafana-jupyter.log"
CADDY_LOG="$RUNTIME_ROOT/caddy.log"
TUNNEL_LOG="$RUNTIME_ROOT/tunnel.log"

install -d -m 0700 \
    "$RUNTIME_ROOT" \
    "$DATA_ROOT" \
    "$DATA_ROOT/artifacts" \
    "$DATA_ROOT/grafana/data" \
    "$DATA_ROOT/grafana/jupyter-data" \
    "$DATA_ROOT/grafana/logs" \
    "$DATA_ROOT/grafana/jupyter-logs" \
    "$DATA_ROOT/grafana/plugins" \
    "$OBSERVABILITY_POSTGRES_SOCKET_DIR"

rm -f \
    "$SUPERVISOR_PID_FILE" \
    "$POSTGRES_PID_FILE" \
    "$BROKER_PID_FILE" \
    "$GRAFANA_PID_FILE" \
    "$JUPYTER_GRAFANA_PID_FILE" \
    "$CADDY_PID_FILE" \
    "$TUNNEL_PID_FILE" \
    "$PUBLIC_URL_FILE"
: >"$POSTGRES_LOG"
: >"$BROKER_LOG"
: >"$GRAFANA_LOG"
: >"$JUPYTER_GRAFANA_LOG"
: >"$CADDY_LOG"
: >"$TUNNEL_LOG"
printf '%s\n' "$$" >"$SUPERVISOR_PID_FILE"

postgres_pid=
broker_pid=
grafana_pid=
jupyter_grafana_pid=
caddy_pid=
tunnel_pid=

terminate_pid() {
    local pid=${1:-}
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
    fi
}

wait_pid() {
    local pid=${1:-}
    if [[ -n "$pid" ]]; then
        wait "$pid" 2>/dev/null || true
    fi
}

stop_tunnel() {
    terminate_pid "$tunnel_pid"
    wait_pid "$tunnel_pid"
    tunnel_pid=
    rm -f "$TUNNEL_PID_FILE" "$PUBLIC_URL_FILE"
}

stop_core_stack() {
    terminate_pid "$caddy_pid"
    terminate_pid "$jupyter_grafana_pid"
    terminate_pid "$grafana_pid"
    terminate_pid "$broker_pid"
    terminate_pid "$postgres_pid"
    wait_pid "$caddy_pid"
    wait_pid "$jupyter_grafana_pid"
    wait_pid "$grafana_pid"
    wait_pid "$broker_pid"
    wait_pid "$postgres_pid"
    caddy_pid=
    jupyter_grafana_pid=
    grafana_pid=
    broker_pid=
    postgres_pid=
    rm -f \
        "$CADDY_PID_FILE" \
        "$JUPYTER_GRAFANA_PID_FILE" \
        "$GRAFANA_PID_FILE" \
        "$BROKER_PID_FILE" \
        "$POSTGRES_PID_FILE"
}

cleanup() {
    trap - EXIT
    stop_tunnel
    stop_core_stack
    rm -f \
        "$SUPERVISOR_PID_FILE" \
        "$PUBLIC_URL_FILE.$$"
}

terminate() {
    exit 0
}

trap cleanup EXIT
trap terminate INT TERM

process_alive() {
    local pid=${1:-}
    [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null
}

core_alive() {
    process_alive "$postgres_pid" &&
        process_alive "$broker_pid" &&
        process_alive "$grafana_pid" &&
        process_alive "$jupyter_grafana_pid" &&
        process_alive "$caddy_pid"
}

start_postgres() {
    printf '[supervisor] %s starting PostgreSQL\n' \
        "$(date --utc --iso-8601=seconds)" >>"$POSTGRES_LOG"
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
        >>"$POSTGRES_LOG" 2>&1 &
    postgres_pid=$!
    printf '%s\n' "$postgres_pid" >"$POSTGRES_PID_FILE"

    for _attempt in {1..200}; do
        if "$OBSERVABILITY_POSTGRES_BIN_DIR/pg_isready" \
            --quiet \
            --host=127.0.0.1 \
            --port="$OBSERVABILITY_POSTGRES_PORT"; then
            return 0
        fi
        if ! process_alive "$postgres_pid"; then
            return 1
        fi
        sleep 0.1
    done
    return 1
}

start_broker() {
    printf '[supervisor] %s starting broker\n' \
        "$(date --utc --iso-8601=seconds)" >>"$BROKER_LOG"
    "$APP_ROOT/.venv/bin/python" "$APP_ROOT/server.py" \
        --bind 127.0.0.1 \
        --port "$BROKER_PORT" \
        --cache-root "$DATA_ROOT/artifacts" \
        --max-runs 64 \
        --max-artifact-mib 64 \
        >>"$BROKER_LOG" 2>&1 &
    broker_pid=$!
    printf '%s\n' "$broker_pid" >"$BROKER_PID_FILE"

    for _attempt in {1..200}; do
        if curl --silent --fail \
            "http://127.0.0.1:$BROKER_PORT/healthz" >/dev/null; then
            return 0
        fi
        if ! process_alive "$broker_pid"; then
            return 1
        fi
        sleep 0.1
    done
    return 1
}

launched_grafana_pid=
launch_grafana() {
    local port=$1
    local data_directory=$2
    local logs_directory=$3
    local root_url=$4
    local output_log=$5

    (
        export GF_PATHS_DATA="$data_directory"
        export GF_PATHS_LOGS="$logs_directory"
        export GF_PATHS_PLUGINS="$DATA_ROOT/grafana/plugins"
        export GF_PATHS_PROVISIONING="$APP_ROOT/grafana/provisioning"
        export GF_SERVER_HTTP_ADDR=127.0.0.1
        export GF_SERVER_HTTP_PORT="$port"
        export GF_SERVER_ENABLE_GZIP=true
        if [[ -n "$root_url" ]]; then
            export GF_SERVER_ROOT_URL="$root_url"
            export GF_SERVER_SERVE_FROM_SUB_PATH=false
        else
            unset GF_SERVER_ROOT_URL GF_SERVER_SERVE_FROM_SUB_PATH
        fi
        export GF_USERS_ALLOW_SIGN_UP=false
        export GF_USERS_DEFAULT_THEME=dark
        export GF_AUTH_ANONYMOUS_ENABLED=true
        export GF_AUTH_ANONYMOUS_ORG_NAME="Main Org."
        export GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer
        export GF_AUTH_DISABLE_LOGIN_FORM=true
        export GF_SECURITY_DISABLE_GRAVATAR=true
        export GF_ANALYTICS_REPORTING_ENABLED=false
        export GF_ANALYTICS_CHECK_FOR_UPDATES=false
        export GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false
        export GF_UNIFIED_ALERTING_ENABLED=false
        export GF_ALERTING_ENABLED=false
        export GF_NEWS_NEWS_FEED_ENABLED=false
        export GF_PLUGINS_PREINSTALL=
        export GF_DATABASE_WAL=true
        export GF_LOG_MODE=console
        export GF_LOG_LEVEL=warn
        export GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH="$OBSERVABILITY_DASHBOARD_PATH/run-overview.json"
        cd "$RUN_OBSERVATORY_GRAFANA_HOME"
        exec "$RUN_OBSERVATORY_GRAFANA_HOME/bin/grafana" server \
            --homepath "$RUN_OBSERVATORY_GRAFANA_HOME"
    ) >>"$output_log" 2>&1 &
    launched_grafana_pid=$!
}

start_grafana() {
    printf '[supervisor] %s starting Grafana\n' \
        "$(date --utc --iso-8601=seconds)" >>"$GRAFANA_LOG"
    launch_grafana \
        "$GRAFANA_PORT" \
        "$DATA_ROOT/grafana/data" \
        "$DATA_ROOT/grafana/logs" \
        "" \
        "$GRAFANA_LOG"
    grafana_pid=$launched_grafana_pid
    printf '%s\n' "$grafana_pid" >"$GRAFANA_PID_FILE"

    for _attempt in {1..300}; do
        if curl --silent --fail \
            "http://127.0.0.1:$GRAFANA_PORT/api/health" >/dev/null; then
            return 0
        fi
        if ! process_alive "$grafana_pid"; then
            return 1
        fi
        sleep 0.1
    done
    return 1
}

start_jupyter_grafana() {
    local root_url
    root_url="${JUPYTER_SERVER_PUBLIC_URL%/}/proxy/$PROXY_PORT/"
    printf '[supervisor] %s starting Jupyter-prefixed Grafana\n' \
        "$(date --utc --iso-8601=seconds)" >>"$JUPYTER_GRAFANA_LOG"
    launch_grafana \
        "$JUPYTER_GRAFANA_PORT" \
        "$DATA_ROOT/grafana/jupyter-data" \
        "$DATA_ROOT/grafana/jupyter-logs" \
        "$root_url" \
        "$JUPYTER_GRAFANA_LOG"
    jupyter_grafana_pid=$launched_grafana_pid
    printf '%s\n' "$jupyter_grafana_pid" >"$JUPYTER_GRAFANA_PID_FILE"

    for _attempt in {1..300}; do
        if curl --silent --fail \
            "http://127.0.0.1:$JUPYTER_GRAFANA_PORT/api/health" >/dev/null; then
            return 0
        fi
        if ! process_alive "$jupyter_grafana_pid"; then
            return 1
        fi
        sleep 0.1
    done
    return 1
}

start_caddy() {
    printf '[supervisor] %s starting Caddy\n' \
        "$(date --utc --iso-8601=seconds)" >>"$CADDY_LOG"
    "$RUN_OBSERVATORY_CADDY_BIN" run \
        --config "$APP_ROOT/deployment/Caddyfile" \
        --adapter caddyfile \
        >>"$CADDY_LOG" 2>&1 &
    caddy_pid=$!
    printf '%s\n' "$caddy_pid" >"$CADDY_PID_FILE"

    for _attempt in {1..200}; do
        if curl --silent --fail \
            "http://127.0.0.1:$PROXY_PORT/api/health" >/dev/null &&
            curl --silent --fail \
                "http://127.0.0.1:$PROXY_PORT/healthz" >/dev/null; then
            return 0
        fi
        if ! process_alive "$caddy_pid"; then
            return 1
        fi
        sleep 0.1
    done
    return 1
}

start_core_stack() {
    start_postgres &&
        start_broker &&
        start_grafana &&
        start_jupyter_grafana &&
        start_caddy
}

start_tunnel() {
    local first_log_line
    local public_url
    local public_url_tmp="$PUBLIC_URL_FILE.$$"

    rm -f "$TUNNEL_PID_FILE" "$PUBLIC_URL_FILE" "$public_url_tmp"
    printf '[supervisor] %s starting cloudflared\n' \
        "$(date --utc --iso-8601=seconds)" >>"$TUNNEL_LOG"
    first_log_line=$(($(wc -l <"$TUNNEL_LOG") + 1))

    "$RUN_OBSERVATORY_CLOUDFLARED_BIN" tunnel \
        --no-autoupdate \
        --url "http://127.0.0.1:$PROXY_PORT" \
        >>"$TUNNEL_LOG" 2>&1 &
    tunnel_pid=$!
    printf '%s\n' "$tunnel_pid" >"$TUNNEL_PID_FILE"

    for _attempt in {1..150}; do
        public_url=$(
            awk -v start="$first_log_line" '
                NR >= start &&
                match($0, /https:\/\/[a-z0-9-]+\.trycloudflare\.com/) {
                    print substr($0, RSTART, RLENGTH)
                    exit
                }
            ' "$TUNNEL_LOG"
        )
        if [[ -n "$public_url" ]]; then
            printf '%s/\n' "$public_url" >"$public_url_tmp"
            mv -f -- "$public_url_tmp" "$PUBLIC_URL_FILE"
            printf '[supervisor] %s public dashboard: %s/\n' \
                "$(date --utc --iso-8601=seconds)" \
                "$public_url" >>"$TUNNEL_LOG"
            return 0
        fi
        if ! core_alive || ! process_alive "$tunnel_pid"; then
            return 1
        fi
        sleep 0.2
    done

    printf '[supervisor] %s cloudflared did not publish a URL in 30 seconds\n' \
        "$(date --utc --iso-8601=seconds)" >>"$TUNNEL_LOG"
    return 1
}

core_failures=0
while true; do
    core_started_at=$SECONDS
    if ! start_core_stack; then
        printf '[supervisor] %s core startup failed\n' \
            "$(date --utc --iso-8601=seconds)" >>"$BROKER_LOG"
        stop_core_stack
        core_failures=$((core_failures + 1))
        if ((core_failures >= 5)); then
            core_retry_delay=15
        else
            core_retry_delay=$((1 << (core_failures - 1)))
        fi
        sleep "$core_retry_delay"
        continue
    fi

    tunnel_failures=0
    while core_alive; do
        tunnel_started_at=$SECONDS
        if ! start_tunnel; then
            stop_tunnel
            if ! core_alive; then
                break
            fi
            tunnel_failures=$((tunnel_failures + 1))
            if ((tunnel_failures >= 5)); then
                tunnel_retry_delay=15
            else
                tunnel_retry_delay=$((1 << (tunnel_failures - 1)))
            fi
            printf '[supervisor] %s retrying cloudflared in %s second(s)\n' \
                "$(date --utc --iso-8601=seconds)" \
                "$tunnel_retry_delay" >>"$TUNNEL_LOG"
            sleep "$tunnel_retry_delay"
            continue
        fi

        set +e
        wait -n \
            "$postgres_pid" \
            "$broker_pid" \
            "$grafana_pid" \
            "$jupyter_grafana_pid" \
            "$caddy_pid" \
            "$tunnel_pid"
        set -e

        if ! core_alive; then
            break
        fi

        tunnel_lifetime=$((SECONDS - tunnel_started_at))
        stop_tunnel
        if ((tunnel_lifetime >= 60)); then
            tunnel_failures=0
        fi
        tunnel_failures=$((tunnel_failures + 1))
        if ((tunnel_failures >= 5)); then
            tunnel_retry_delay=15
        else
            tunnel_retry_delay=$((1 << (tunnel_failures - 1)))
        fi
        printf '[supervisor] %s restarting cloudflared in %s second(s)\n' \
            "$(date --utc --iso-8601=seconds)" \
            "$tunnel_retry_delay" >>"$TUNNEL_LOG"
        sleep "$tunnel_retry_delay"
    done

    printf '[supervisor] %s core process stopped; restarting stack\n' \
        "$(date --utc --iso-8601=seconds)" >>"$BROKER_LOG"
    stop_tunnel
    stop_core_stack
    core_lifetime=$((SECONDS - core_started_at))
    if ((core_lifetime >= 60)); then
        core_failures=0
    fi
    core_failures=$((core_failures + 1))
    if ((core_failures >= 5)); then
        core_retry_delay=15
    else
        core_retry_delay=$((1 << (core_failures - 1)))
    fi
    sleep "$core_retry_delay"
done
