# Run observatory

This directory contains a self-hosted Grafana observability service for sparse HPC experiments.
Grafana is the presentation layer, PostgreSQL is the operational telemetry store, and the Python
broker owns persistent experiment connections and bounded data requests.

The complete protocol and evidence boundary live in `DESIGN.md`.

## Service layout

- Grafana reads typed PostgreSQL views through `observability_reader`.
- The broker writes the append-only journal and current snapshots through
  `observability_writer`.
- Experiment providers use one persistent WebSocket for telemetry, logs, catalogs, artifact
  responses, sample feeds, and server commands.
- Nginx exposes one HTTPS endpoint. PostgreSQL, Grafana, and the broker remain on loopback.
- Checkpoint and sample bytes stay in the broker artifact directory rather than PostgreSQL.

Grafana provisioning lives under `grafana/`. Running `grafana/generate_dashboards.py` reproduces
the four checked-in dashboard JSON files.

## Browser dashboards

The four dashboards share one fixed-order Experiment dropdown.

- Overview contains red Energy, its orange moving average, ESS, and a compact runtime summary.
- Logs contains the merged telemetry-event and provider-log stream with level and component
  filters.
- Run description contains fixed Section, Field, and Value columns for identity, parameters,
  hardware, software, and dependency versions.
- Data contains catalog refresh, sample-feed controls, artifact requests, cached downloads, and
  request status.

The Overview grid fits a 1920 by 1080 display. The Energy query adds an invisible quantized floor
below successive all-time lows, which prevents a tiny new low from changing the vertical scale on
every update.

## Local Python environment

Creating a virtual environment and installing packages are separate operations.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

The production broker reads PostgreSQL credentials from `OBSERVABILITY_DATABASE_URL`.

```sh
export OBSERVABILITY_DATABASE_URL='postgresql://observability_writer:password@127.0.0.1:5432/observability'
export OBSERVABILITY_INGEST_TOKEN='replace-with-a-random-provider-token'
python server.py
```

The JSON Lines fallback remains available for protocol development without PostgreSQL.

```sh
python server.py \
  --state-file var/state.jsonl
```

It does not populate Grafana and is not the hosted configuration.

## Demo providers

Start three persistent synthetic providers after the broker is reachable.

```sh
python demo_producer.py \
  --server-url wss://dashboard.example.org \
  --runs 3
```

The provider connections are established in preset order before concurrent updates begin. Their
positions therefore remain fixed even though the runs update at different speeds.

Each provider registers its UUID, description, parameters, hardware, library identity, and
dependency versions. It then streams telemetry and structured logs, advertises PEPS and
double-layer-environment checkpoints, retains recent sample iterations, and answers Data
dashboard requests over the same WebSocket.

The normal sample frame has shape `[4096, 32, 32]`, dtype `u8`, and exactly 4,194,304 payload
bytes.

## JSC Cloud target

JSC Cloud is OpenStack infrastructure. It supplies virtual machines with root access over SSH
rather than a time-limited JupyterLab process. The public `SCS-1L:4:20n` flavor has one vCPU,
4 GB RAM, and a 20-GB root disk. [JSC Cloud configuration](https://apps.fz-juelich.de/jsc/hps/jsccloud/configuration.html)

One vCPU and 4 GB RAM are sufficient for roughly ten one-hertz producers. Use the 4-GB flavor
rather than a 12-hour JupyterLab session. The root filesystem is ephemeral according to the JSC
storage model, so PostgreSQL and artifacts belong on an attached persistent Cinder volume.

JSC Cloud permits global inbound HTTPS on 443 and SSH on 22. PostgreSQL 5432 is reachable from HPC
systems at the perimeter, but this deployment deliberately does not expose it. Providers and
browsers both use HTTPS 443 through Nginx. [JSC Cloud network policy](https://apps.fz-juelich.de/jsc/hps/jsccloud/network.html)

## Native Rocky Linux installation

Create a Rocky Linux 9 VM, attach a persistent volume of at least 30 GB, and mount it at
`/srv/observability`. A larger volume is appropriate if ten producers will run continuously for
months.

The initial mount shape is shown below. Replace the device path with the attached Cinder device.

```sh
sudo mkfs.xfs /dev/disk/by-id/REPLACE_WITH_CINDER_DEVICE
sudo mkdir -p /srv/observability
sudo mount /dev/disk/by-id/REPLACE_WITH_CINDER_DEVICE /srv/observability
findmnt /srv/observability
```

Add the filesystem UUID to `/etc/fstab` before continuing. Copy this directory to the VM and run
the native installer.

```sh
sudo deployment/install_native_rocky.sh
sudo /opt/run-observatory/app/deployment/bootstrap_database.sh
```

The installer performs these bounded operations.

- Install PostgreSQL 16, Grafana OSS, Nginx, Python 3.11, and systemd units from native RPM
  packages.
- Put PostgreSQL data, Grafana state, and broker artifacts on `/srv/observability`.
- Create a Python virtual environment under `/opt/run-observatory`.
- Install the provisioned data source and dashboards.
- Start PostgreSQL.

The database bootstrap prompts for separate writer and reader passwords. Use hexadecimal secrets
so they can be placed in a PostgreSQL connection URI without escaping.

```sh
openssl rand -hex 32
openssl rand -hex 32
openssl rand -hex 32
```

Put the writer password and provider token in `/etc/observability/broker.env`. Put the reader
password and final hostname in `/etc/observability/grafana.env`. Both files must remain mode 600.

## HTTPS and browser authentication

Create a DNS record for the VM floating IP and obtain a certificate for that hostname. Copy
`deployment/nginx-observability.conf.template` to
`/etc/nginx/conf.d/observability.conf`, replace every `DASHBOARD_HOSTNAME`, and create the browser
password file.

```sh
sudo htpasswd -c /etc/nginx/observability.htpasswd daniel
sudo nginx -t
```

The supplied Nginx configuration uses HTTP Basic authentication as Grafana's authentication proxy.
It also supplies the trusted user header used by bounded Grafana actions. Provider ingestion and
WebSockets do not use browser authentication. They require the separate bearer token.

Do not expose ports 3000, 5432, or 8765 in the OpenStack security group or the VM firewall. Allow
22 only from expected administration addresses and 443 from the required browser and HPC source
ranges.

Enable the remaining services after TLS and both environment files are complete.

```sh
sudo systemctl enable --now grafana-server.service
sudo systemctl enable --now observability-broker.service
sudo systemctl enable --now nginx.service
```

Verify the internal and external surfaces.

```sh
curl --fail http://127.0.0.1:8765/healthz
curl --fail --user daniel https://dashboard.example.org/broker/healthz
sudo systemctl --no-pager status \
  postgresql-16.service \
  grafana-server.service \
  observability-broker.service \
  nginx.service
```

## Provider connection

An experiment opens one WebSocket.

```text
wss://dashboard.example.org/api/v2/experiments/{run_uuid}/connect
```

Its first text frame is a version-two registration. The server replies with the connection
identifier, fixed display order, reconnect flag, and the last accepted event, log, and catalog
positions.

Later text frames carry version-one telemetry events, logs, catalogs, unavailable responses, and
pongs. Server commands can request a catalog or artifact, change the sample subscription, or ping
the provider. Version two has no scheduler, shell, cancellation, restart, or parameter-mutation
command.

The write token uses `OBSERVABILITY_INGEST_TOKEN` as a Bearer header. Query tokens exist only for
provider clients that cannot set WebSocket headers.

## Public broker API

| Method | Path | Result |
|---|---|---|
| `GET` | `/healthz` | Process, database, run, and connection health |
| `GET` | `/api/v1/runs` | Fixed-order compact run summaries |
| `GET` | `/api/v1/runs/{run_uuid}` | One complete reduced run |
| `POST` | `/api/v1/events` | Compatibility ingest for low-feature producers |
| `POST` | `/api/v1/control/runs/{run_uuid}/catalog` | Request a catalog refresh |
| `POST` | `/api/v1/control/runs/{run_uuid}/artifacts/{artifact_id}` | Request one artifact |
| `PUT` | `/api/v1/control/runs/{run_uuid}/sample-subscription` | Change the sample feed |
| `POST` | `/api/v1/control/runs/{run_uuid}/commands/{command}` | Execute one allowlisted Grafana action |
| `GET` | `/api/v2/artifacts/{run_uuid}/{cache_id}` | Download one cached artifact |
| `WS` | `/api/v2/experiments/{run_uuid}/connect` | Persistent provider session |

The run endpoints support `ETag` and `If-None-Match`.

## Data and evidence boundary

The observatory is an operational view and transfer cache. It is not the source of report
evidence.

A production provider must write its exact events, logs, checkpoint metadata, and structured
summaries independently of dashboard delivery. The demo shows the fan-out shape with `--event-log`.

```sh
python demo_producer.py \
  --event-log var/demo-provider.jsonl
```

For a reportable experiment, the producer-owned JSON Lines or distilled structured output belongs
under that experiment's tracked `out/` directory.

## Grafana licensing

The deployment installs unmodified Grafana OSS, which Grafana publishes under AGPLv3. The project
does not copy Grafana source, Saga components, Saga surface constants, logos, or custom CSS.
[Grafana OSS download and license](https://grafana.com/grafana/download?edition=oss)

A thesis methods section can identify Grafana as software used for observability. If a publication
later includes the Grafana logo or a branded screenshot, review Grafana Labs' separate trademark
policy and request written permission where it requires one.
[Grafana Labs trademark policy](https://grafana.com/trademark-policy/)

## Tests

Run the protocol, reducer, persistence, broker, provider, artifact, and Grafana provisioning suite.

```sh
python -m unittest discover -s . -p '*_test.py'
```
