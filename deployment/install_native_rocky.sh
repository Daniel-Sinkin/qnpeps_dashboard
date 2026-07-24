#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
APP_SOURCE=$(cd -- "$SCRIPT_DIR/.." && pwd)
DATA_ROOT=/srv/observability
INSTALL_ROOT=/opt/run-observatory
MACHINE_ARCH=$(uname -m)

if [[ ${EUID} -ne 0 ]]; then
    echo "[install] run this script as root" >&2
    exit 1
fi

if ! mountpoint --quiet "$DATA_ROOT"; then
    echo "[install] $DATA_ROOT is not a mounted persistent volume" >&2
    echo "[install] attach and mount a JSC Cloud Cinder volume first" >&2
    exit 1
fi

dnf install --assumeyes \
    ca-certificates \
    httpd-tools \
    nginx \
    policycoreutils-python-utils \
    python3.11 \
    python3.11-pip \
    rsync \
    wget

dnf install --assumeyes \
    "https://download.postgresql.org/pub/repos/yum/reporpms/EL-9-${MACHINE_ARCH}/pgdg-redhat-repo-latest.noarch.rpm"
dnf --quiet --assumeyes module disable postgresql
dnf install --assumeyes postgresql16-server

if [[ ! -f /etc/yum.repos.d/grafana.repo ]]; then
    wget --quiet --output-document=/tmp/grafana-repository.key \
        https://rpm.grafana.com/gpg.key
    rpm --import /tmp/grafana-repository.key
    rm --force /tmp/grafana-repository.key
    install --mode 0644 \
        "$SCRIPT_DIR/grafana.repo" \
        /etc/yum.repos.d/grafana.repo
fi
dnf install --assumeyes grafana

id observability >/dev/null 2>&1 \
    || useradd --system --home-dir "$INSTALL_ROOT" --shell /sbin/nologin observability

install --directory --mode 0755 "$INSTALL_ROOT" "$INSTALL_ROOT/app"
rsync --archive --delete \
    --exclude .git/ \
    --exclude .venv/ \
    --exclude __pycache__/ \
    --exclude var/ \
    "$APP_SOURCE/" \
    "$INSTALL_ROOT/app/"
python3.11 -m venv "$INSTALL_ROOT/.venv"
"$INSTALL_ROOT/.venv/bin/python" -m pip install --upgrade pip
"$INSTALL_ROOT/.venv/bin/python" -m pip install \
    --requirement "$INSTALL_ROOT/app/requirements.txt"
chown --recursive observability:observability "$INSTALL_ROOT"

install --directory --owner postgres --group postgres --mode 0700 \
    "$DATA_ROOT/postgresql" \
    "$DATA_ROOT/postgresql/data"
install --directory --owner grafana --group grafana --mode 0750 \
    "$DATA_ROOT/grafana" \
    "$DATA_ROOT/grafana/plugins"
install --directory --owner observability --group observability --mode 0700 \
    "$DATA_ROOT/artifacts"

semanage fcontext --add --type postgresql_db_t \
    "$DATA_ROOT/postgresql(/.*)?" 2>/dev/null \
    || semanage fcontext --modify --type postgresql_db_t \
        "$DATA_ROOT/postgresql(/.*)?"
restorecon --recursive "$DATA_ROOT/postgresql"
setsebool --persistent httpd_can_network_connect on

install --directory --mode 0755 \
    /etc/systemd/system/postgresql-16.service.d \
    /etc/systemd/system/grafana-server.service.d \
    /etc/observability \
    /etc/grafana/dashboards/run-observatory
install --mode 0644 \
    "$SCRIPT_DIR/systemd/postgresql-observability.conf" \
    /etc/systemd/system/postgresql-16.service.d/observability.conf
install --mode 0644 \
    "$SCRIPT_DIR/systemd/grafana-observability.conf" \
    /etc/systemd/system/grafana-server.service.d/observability.conf
install --mode 0644 \
    "$SCRIPT_DIR/systemd/observability-broker.service" \
    /etc/systemd/system/observability-broker.service

install --mode 0644 \
    "$APP_SOURCE/grafana/provisioning/datasources/observability.yaml" \
    /etc/grafana/provisioning/datasources/observability.yaml
install --mode 0644 \
    "$APP_SOURCE/grafana/provisioning/dashboards/observability.yaml" \
    /etc/grafana/provisioning/dashboards/observability.yaml
rsync --archive --delete \
    "$APP_SOURCE/grafana/dashboards/" \
    /etc/grafana/dashboards/run-observatory/

if [[ ! -f /etc/observability/broker.env ]]; then
    install --mode 0600 \
        "$SCRIPT_DIR/broker.env.example" \
        /etc/observability/broker.env
fi
if [[ ! -f /etc/observability/grafana.env ]]; then
    install --mode 0600 \
        "$SCRIPT_DIR/grafana.env.example" \
        /etc/observability/grafana.env
fi

if [[ ! -f "$DATA_ROOT/postgresql/data/PG_VERSION" ]]; then
    runuser --user postgres -- /usr/pgsql-16/bin/initdb \
        --auth-host=scram-sha-256 \
        --auth-local=peer \
        --encoding=UTF8 \
        --pgdata="$DATA_ROOT/postgresql/data"
fi

systemctl daemon-reload
systemctl enable --now postgresql-16.service

echo "[install] native packages and files are installed"
echo "[install] run deployment/bootstrap_database.sh next"
echo "[install] replace every REPLACE value under /etc/observability"
echo "[install] configure Nginx and TLS before enabling the remaining services"
