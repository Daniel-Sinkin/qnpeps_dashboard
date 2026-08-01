# HCP run observatory

This repository deploys a small Grafana dashboard for large, multi-day HCP
end-to-end experiments. It is designed for one JupyterJSC allocation with one
vCPU, at least 2 GiB RAM, and a small number of concurrent runs. The broker
retains up to 64 run records so sequential experiments remain visible.

Grafana refreshes every five seconds. PostgreSQL stores the append-only event
journal and current run snapshots. A Python broker owns provider WebSockets,
artifact transfers, and the bounded control protocol. Caddy presents Grafana
and the broker through one URL, and Cloudflare Quick Tunnel supplies public
ingress without requiring an inbound port.

## One-command setup on a cloud pod

On a fresh cloud pod or any generic Linux x86-64 host:

```sh
git clone https://github.com/Daniel-Sinkin/qnpeps_dashboard.git
cd qnpeps_dashboard
./setup_pod.sh
```

That is the complete procedure; nothing else needs to be prepared or answered.
`setup_pod.sh` assumes no interpreter, no database, and no module system on the
host. It downloads every dependency as a pinned, checksummed artifact:

- a relocatable CPython, so no system Python is required;
- relocatable PostgreSQL binaries, so no database package is required;
- Grafana OSS, Caddy, and `cloudflared`.

When started as `root` it first installs the PostgreSQL runtime libraries
through `apt-get` when available, creates an unprivileged `observatory`
account, transfers ownership of the checkout to it, and re-executes itself as
that account, because PostgreSQL refuses to run as `root`. Override the account
name with `OBSERVATORY_SERVICE_USER`. Started as a normal user it skips that
phase. Note that after the root path the checkout is owned by `observatory`, so
later `git` commands run as `root` may need
`git config --global --add safe.directory`.

It then creates the environment, generates all secrets, initializes a private
database cluster, provisions the schema and dashboards, runs the test suite, and
launches the supervised stack detached through `setsid`. Every port is
overridable; see the `RUN_OBSERVATORY_*` and `OBSERVABILITY_POSTGRES_PORT`
defaults in the script. The command is idempotent and preserves secrets,
PostgreSQL data, Grafana state, and cached artifacts across runs.

At completion it probes the public URL and reports whether the tunnel actually
carries traffic. A Quick Tunnel needs outbound port **7844**; `cloudflared`
registers a hostname over port 443 even when 7844 is blocked, so a blocked host
otherwise prints a valid-looking URL that answers every request with HTTP 530.
The probe turns that into an explicit `UNREACHABLE` line rather than a silent
failure.

## One-command setup on JupyterJSC

On a fresh JupyterJSC allocation:

```sh
git clone https://github.com/Daniel-Sinkin/qnpeps_dashboard.git
cd qnpeps_dashboard
./setup.sh
```

That is the complete installation procedure. `setup.sh`:

- creates the Python environment;
- downloads pinned, checksummed Grafana OSS, Caddy, and `cloudflared`
  binaries;
- loads JSC's PostgreSQL module and initializes a private database cluster;
- generates all service secrets;
- creates the database, roles, schema, views, and Grafana provisioning;
- runs the test suite; and
- launches the complete stack under a Jupyter-managed supervisor.

The command is idempotent. Running it again preserves secrets, PostgreSQL
data, Grafana state, and cached artifacts.

The supported deployment target is a Linux x86-64 JupyterJSC allocation with
Python 3.11 or newer and the JSC PostgreSQL module collection.

## URLs

At completion, `setup.sh` prints:

- a public `https://…trycloudflare.com/` Grafana URL; and
- a JupyterHub-authenticated `/proxy/8080/` URL for solo development.

The public URL is stored in `.runtime/public-url`. Quick Tunnel hostnames
change when `cloudflared` or the full stack is restarted.

The public route layout is:

| Path | Destination |
|---|---|
| `/` | Redirect to the overview dashboard, starting at the data |
| `/broker/view/{uid}` | Redirect to one dashboard, starting at the data |
| `/d/*` | Grafana |
| `/broker/*` | Broker controls and artifact downloads |
| `/api/v1/events` | Token-authenticated HTTP ingestion |
| `/broker/api/v1/control/forget-runs` | Control-token reset of the in-memory run list |
| `/api/v2/experiments/*` | Token-authenticated provider WebSockets |
| `/healthz` | Broker health |

Grafana is intentionally available as an anonymous Viewer. Caddy routes
Jupyter-authenticated requests to a prefix-aware Grafana frontend and public
requests to a root-mounted frontend; both use the same provisioned dashboards
and PostgreSQL telemetry. PostgreSQL and all component ports bind only to
loopback.

## Dashboards

The provisioned `Run observatory` folder contains:

- **Run overview** — energy with its moving average, the relative one-iteration
  energy step, effective sample size, and a summary table carrying progress,
  timing, latest energy and ESS, core hours, GPU delivery, per-GPU memory,
  checkpoint count and volume, and incidents;
- **Run logs** — merged structured events and provider logs with level and
  component filters.

Both dashboards use the same Experiment selector and a five-second refresh
interval. The selector re-queries on every refresh, so clearing and restarting
the runs cannot leave a dashboard holding a run that no longer exists.

The energy step chart is relative rather than absolute, in percent of the
previous iteration, because the runs converge to different energies and a
scale-free step stays comparable between them and legible as a run settles.

The summary table reports checkpoint volume from a fixed per-checkpoint size
(`CHECKPOINT_MEGABYTES` in `grafana/generate_dashboards.py`), because the
checkpoint stream carries metadata only. Per-GPU memory rows all report the same
figure: `progress.sample` carries one GPU memory pair, so distinguishing the
cards would need a new protocol field and a matching view column.

### Default time range

Ranges are relative, never absolute. A dashboard left open on a screen has to
follow a demo reset, and Grafana only re-evaluates a range that is expressed
relative to `now`; an absolute start would freeze the window on a cycle whose
telemetry has since been cleared, leaving the panels empty.

The dashboards default to `now-10m`, which matches the demo cycle. `/` and
`/broker/view/{uid}` redirect to a dashboard with the window widened to the age
of the earliest run it can see, so a run older than the floor is still shown
whole on entry. The earliest run is read from `observability.current_summary`,
the same view the Experiment selector uses, so the range matches what the panels
can show even after the telemetry tables are cleared behind a running broker.
The in-memory store is only the fallback for the non-PostgreSQL backends.

In-dashboard navigation uses canonical `/d/{uid}/{uid}` routes. Grafana's own
router handles link clicks inside the app, so a path it does not recognise, such
as a broker redirect, renders its "page not found" instead of leaving the app.

## Operations

```sh
./deployment/jupyter_status.sh
./deployment/jupyter_restart.sh
./deployment/jupyter_stop.sh
./deployment/jupyter_start.sh
```

The supervisor restarts the whole local stack when PostgreSQL, the broker,
either Grafana frontend, or Caddy exits. If only `cloudflared` exits, it keeps
the local stack running and recreates the Quick Tunnel with a bounded backoff.
A recreated Quick Tunnel receives a new public URL.

Logs are under `.runtime/`:

```text
postgresql.log
server.log
grafana.log
grafana-jupyter.log
caddy.log
tunnel.log
```

Persistent data is under `var/jupyter/`:

```text
postgresql/
grafana/
artifacts/
```

Secrets are stored with mode `0600` in `.runtime/dashboard.env`. Do not commit
or share that file.

## Connect an experiment

Load the generated provider token:

```sh
set -a
source .runtime/dashboard.env
set +a
```

Providers connect one persistent WebSocket:

```text
wss://PUBLIC_HOST/api/v2/experiments/{run_uuid}/connect
```

Send `OBSERVABILITY_INGEST_TOKEN` as a Bearer token. Clients that cannot set
WebSocket headers may use:

```text
wss://PUBLIC_HOST/api/v2/experiments/{run_uuid}/connect?token=INGEST_TOKEN
```

The first frame is a protocol-v2 registration. Subsequent frames carry
telemetry, logs, catalogs, artifacts, and sample data. See `DESIGN.md` for the
protocol and evidence boundary.

## Demo

To generate visible activity from another computer, copy the current public
URL and ingest token from the dashboard host. On that other computer, clone or
update this repository and run:

```sh
export DASHBOARD_URL='https://CURRENT-HOST.trycloudflare.com'
export DASHBOARD_TOKEN='COPIED_INGEST_TOKEN'
python3 public_demo.py
```

`public_demo.py` has no third-party dependencies. It sends three experiments
in parallel through the public HTTPS endpoint, updates progress every five
seconds, sends checkpoint metadata every two seconds, and finishes after ten
minutes. It uses only one-way JSON POST requests and does not transfer sample
or checkpoint files. `--duration`, `--interval`, and `--checkpoint-interval`
can adjust the demo cadence when needed.

`demo_producer.py` remains the protocol-v2 WebSocket simulator used by the
automated integration tests.

### Cycled demo

For a screen that should always show a short, legible window rather than a thin
slice of a multi-hour run:

```sh
setsid nohup ./deployment/demo_cycle.sh >.runtime/demo-cycle.log 2>&1 &
```

Every ten minutes it clears the telemetry and starts three fresh runs, so each
experiment shows one complete trajectory. `DEMO_CYCLE_SECONDS` and
`DEMO_CYCLE_INTERVAL` adjust the cycle length and sample cadence. The script is
not supervised; stop it with `kill -TERM -<pid>` to end the loop and its current
session together.

Each cycle reuses one session name, so the run identities, and therefore the run
UUIDs the Experiment selector holds, stay stable across a reset. Together with
the relative time range and the re-querying selector, a dashboard left open
follows every reset without anyone reloading it.

Clearing happens in two halves, because the broker connects as an append-only
writer with no delete grant. The database owner truncates
`observability.journal` and `observability.run_snapshots`, then
`POST /broker/api/v1/control/forget-runs` releases the matching in-memory
records so the bounded store does not fill up and start refusing registrations.
That endpoint requires `OBSERVABILITY_CONTROL_TOKEN` as a Bearer token and
deliberately ignores the trusted-proxy header the other control routes accept,
so a visitor on the public URL cannot clear the run list.

The synthetic energy is an exponential decay carrying an Ornstein-Uhlenbeck
fluctuation, so consecutive samples stay correlated and the spread contracts as
a run converges. `energy_moving_average` is a real trailing mean over that
series. See the `ENERGY_*` constants in `public_demo.py`.

## Tests

```sh
.venv/bin/python -m unittest discover -s . -p '*_test.py'
```

The older root-only Rocky Linux and systemd files under `deployment/` remain
as reference material. They are not used by `setup.sh`.
