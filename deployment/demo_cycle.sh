#!/usr/bin/env bash
# Restart the synthetic demo on a fixed cycle so a short, legible window of
# telemetry is always on screen. Each cycle clears the previous telemetry and
# starts three fresh runs, so every experiment shows a complete trajectory
# instead of a thin slice of a multi-hour one.
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
APP_ROOT=$(cd -- "$SCRIPT_DIR/.." && pwd)
RUNTIME_ROOT="$APP_ROOT/.runtime"
ENV_FILE="$RUNTIME_ROOT/dashboard.env"

if [[ ! -f "$ENV_FILE" ]]; then
    echo "[cycle] run ./setup_pod.sh first" >&2
    exit 1
fi

set -a
# shellcheck source=/dev/null
source "$ENV_FILE"
set +a

CYCLE_SECONDS=${DEMO_CYCLE_SECONDS:-600}
CYCLE_INTERVAL=${DEMO_CYCLE_INTERVAL:-2}
DEMO_CYCLE_SESSION=${DEMO_CYCLE_SESSION:-demo}
PROXY_PORT=${RUN_OBSERVATORY_PROXY_PORT:-8080}
RETRY_SECONDS=15

stamp() {
    date --utc --iso-8601=seconds
}

# The broker connects as an append-only writer with no delete grant, so the
# owner clears the tables out of band, and the broker is then told to release
# the matching in-memory records. Doing only the first would leave stale runs
# in the bounded store until it refused new registrations.
flush_telemetry() {
    "$OBSERVABILITY_POSTGRES_BIN_DIR/psql" \
        --host "$OBSERVABILITY_POSTGRES_SOCKET_DIR" \
        --port "$OBSERVABILITY_POSTGRES_PORT" \
        --username "$(id -un)" \
        --dbname observability \
        --quiet \
        --no-psqlrc \
        --command "TRUNCATE observability.journal, observability.run_snapshots" \
        || return 1
    curl \
        --silent \
        --fail \
        --show-error \
        --request POST \
        --header "Authorization: Bearer $OBSERVABILITY_CONTROL_TOKEN" \
        "http://127.0.0.1:${PROXY_PORT}/broker/api/v1/control/forget-runs" \
        >/dev/null || return 1
}

echo "[cycle] $(stamp) cycling every ${CYCLE_SECONDS}s at ${CYCLE_INTERVAL}s cadence"

while true; do
    if ! flush_telemetry; then
        echo "[cycle] $(stamp) flush failed; retrying in ${RETRY_SECONDS}s" >&2
        sleep "$RETRY_SECONDS"
        continue
    fi
    echo "[cycle] $(stamp) telemetry cleared; starting a fresh session"
    # A fixed session keeps the run identities, and therefore the run UUIDs the
    # Experiment selector holds, stable from one cycle to the next. A generated
    # per-cycle session would invalidate an open dashboard's selection on every
    # reset.
    if ! "$APP_ROOT/.venv/bin/python" "$APP_ROOT/push_iterations.py" \
        --url "http://127.0.0.1:${PROXY_PORT}" \
        --session "$DEMO_CYCLE_SESSION" \
        --duration "$CYCLE_SECONDS" \
        --interval "$CYCLE_INTERVAL" \
        --checkpoint-interval "$CYCLE_INTERVAL"; then
        echo "[cycle] $(stamp) session ended early; restarting" >&2
        sleep "$RETRY_SECONDS"
    fi
done
