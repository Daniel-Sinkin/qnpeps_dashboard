# Observability management service design

This document fixes the third dashboard and telemetry transport boundary. It supersedes the
custom Dash presentation from 2026-07-24 with stock self-hosted Grafana, PostgreSQL, and the
existing persistent experiment broker.

## Goal

Provide one hosted or local management service for about ten concurrent HPC experiments. Each
experiment registers once, reconnects by UUID, sends sparse telemetry and logs, advertises its
available data, and receives bounded data requests or subscription changes from the service.

The service remains independent of tensor-network implementation code. Project adapters decide
how PEPS state, double-layer environments, samples, checkpoints, and runtime events map into the
protocol.

## Evidence boundary

The service is an operational view and transfer cache, not an experiment referee. A production
run writes its exact events, logs, checkpoint metadata, and structured summaries to experiment
output independently of dashboard delivery. Files pulled into the management cache may be removed
without changing an experiment claim.

The experiment provider writes the same JSON records it sends to an optional producer-owned JSON
Lines file. That fan-out is the reference integration shape.

## Process topology

The service has four independently replaceable processes.

- Stock Grafana OSS supplies the browser dashboards and performs one-second PostgreSQL queries.
- PostgreSQL holds the append-only validated record journal and current run snapshots.
- FastAPI and Uvicorn supply health, JSON compatibility endpoints, downloads, control actions, and
  experiment WebSockets.
- Nginx terminates TLS, authenticates browser users, and routes Grafana and broker paths.

A thread-safe reducer in the broker serializes accepted state mutations. One asynchronous
connection session exists per live experiment UUID. The broker is the only database writer.
Grafana connects through a role restricted to `SELECT` on reporting views.

The browser never connects to an experiment provider. Persistent connections are reserved for
providers because they need server-to-provider commands and provider-to-server streaming.

Grafana remains an unmodified operating-system package. Dash, Plotly, custom dashboard CSS, and
Grafana Saga source are not runtime dependencies.

## Deployment target

The production target is one native Rocky Linux virtual machine in JSC Cloud. The normal shape is
one vCPU and 4 GB RAM. PostgreSQL, Grafana, Nginx, and the broker run as systemd services without a
container runtime.

JSC Cloud is an OpenStack infrastructure service. It supplies persistent virtual machines with SSH
and root access. A time-limited JupyterLab session is not the production host because its lifetime
does not match an always-on database and management endpoint.

The virtual-machine root filesystem is not the durable data boundary. A persistent Cinder volume
holds PostgreSQL data, the Grafana state directory, and the broker artifact cache. Only ports 22
and 443 are exposed by the instance security group. PostgreSQL 5432, Grafana 3000, and broker 8765
remain loopback-only.

## Stable run identity and order

Every experiment has a UUID generated before its first connection. The human-readable `run_id`
is a short label and is not the reconnect key.

The first accepted registration assigns an immutable display position. Telemetry revisions,
status changes, completion time, reconnects, and browser refreshes never reorder the run selector.
Reconnecting the same UUID updates registration metadata in place and preserves all reduced state.

The server rejects a reconnect when the UUID exists with a different `run_id`. One live connection
per UUID is authoritative. A new authenticated connection replaces an older connection only after
its registration is accepted.

## Provider WebSocket

An experiment connects to the path below.

```text
/api/v2/experiments/{run_uuid}/connect
```

The first frame is one registration object.

```json
{
  "type": "register",
  "protocol_version": 2,
  "run_uuid": "c9b56974-5047-5b57-9a4e-7e7eed0ec08f",
  "run_id": "jupiter-l32d7",
  "registration": {
    "title": "Jupiter L32 D7 async pipeline",
    "description": "Staleness and throughput qualification",
    "parameters": {
      "lattice": [32, 32],
      "bond_dimension": 7,
      "samples": 4096
    },
    "hardware": {
      "system": "JUPITER Booster",
      "hostname": "jupiter-login",
      "scheduler": "Slurm",
      "nodes": 8,
      "cpu": "Arm Neoverse V2",
      "gpu_model": "GH200",
      "gpus_per_node": 4,
      "gpu_memory_gib": 96
    },
    "software": {
      "library_name": "cuQuantumNaturalfPEPS",
      "library_version": "0.1.0",
      "library_git_sha": "0123456789abcdef",
      "cuda": "13.0",
      "julia": "1.11.5",
      "driver": "580.65",
      "dependencies": {
        "CUDA.jl": "5.8.2"
      }
    },
    "sample_retention_iterations": 3
  }
}
```

The server replies with `registered`, the current connection identifier, the last accepted event
sequence, and whether this was a reconnect. A provider resumes above that sequence. Retrying the
latest canonical-equivalent event remains idempotent.

The write token uses `OBSERVABILITY_INGEST_TOKEN`. It may be supplied as a Bearer header. Query
tokens are accepted only for provider libraries that cannot set headers and should not be used in
ordinary deployments.

## Provider messages

Text frames are bounded JSON objects.

| Type | Purpose |
|---|---|
| `event` | Carry one version-one telemetry event |
| `log` | Carry one timestamped component, level, message, and optional iteration |
| `catalog` | Replace the current available-artifact catalog |
| `artifact.unavailable` | Close a request that cannot be served |
| `pong` | Confirm provider liveness |

The existing telemetry event envelope remains version one. Its `run_id` must match the registered
run. The reducer retains Energy, ESS, allocation, checkpoint, progress, GPU, memory, and incident
state.

Logs are retained as a bounded per-run deque and rendered as escaped plain text. A full durable log
may also be advertised and pulled as an artifact.

## Server commands

The management service sends only an allowlisted set of commands.

| Type | Purpose |
|---|---|
| `request.catalog` | Ask the provider to refresh artifact availability |
| `request.artifact` | Pull one advertised artifact by identifier |
| `subscribe.samples` | Enable or disable the bounded recent-sample feed |
| `ping` | Check connection liveness |

No scheduler, shell, cancellation, restart, or parameter-update command exists in version two.
Those actions require a separate authorization and safety design.

## Artifact catalog

Each artifact descriptor has a stable `artifact_id`, `kind`, label, iteration or checkpoint
correlation, byte size, content type, encoding, temporary flag, and optional array metadata.

Canonical kinds include `peps`, `double_layer_environment`, `samples`, `checkpoint`, `log`, and
`other`.

PEPS and double-layer environments are advertised as checkpoint artifacts. They stay on the
experiment side until requested. Sample descriptors may represent temporarily retained recent
iterations.

The Data panel shows remote availability, cache state, size, iteration, and expiry. A request
button sends `request.artifact` over the experiment connection. Cached files receive a download
link from the management service.

## Binary frames

Artifact data uses a binary envelope.

```text
four-byte unsigned big-endian JSON header length
UTF-8 JSON header
raw payload
```

The header contains `type`, `request_id`, `artifact_id`, `kind`, `encoding`, `content_type`,
`size_bytes`, optional `iteration`, and optional `shape` and `dtype`.

The payload size must equal `size_bytes`. Identifiers are server-validated and never become raw
filesystem paths. A request may receive at most one binary response.

Samples use `dtype` equal to `u8` and `encoding` equal to `raw`. The normal sample shape is
`[4096, 32, 32]`, which is 4,194,304 bytes. The validator checks the shape product against the
payload. The management cache retains only the configured number of recent sample iterations per
run and removes older temporary files.

## Sample subscription

The Data panel can enable the samples feed for the selected run. The server sends one
`subscribe.samples` command with the requested retention count. While enabled, the provider sends
each completed iteration as an unsolicited binary artifact frame.

The management service acknowledges each accepted sample. Disconnecting does not imply a standing
subscription after reconnect. The provider waits for a new command.

Subscription transfers are operational copies. Production evidence still comes from the
experiment-owned retained data or committed summaries.

## Browser dashboards

The run selector stays in first-registration order. Four provisioned Grafana dashboards share the
same `run` template variable and carry it through dashboard links.

## Compact desktop presentation

The browser presentation targets a fixed 1920 by 1080 operations display. The document itself must
not scroll at that size. Logs and unbounded data listings may scroll inside their assigned region
without moving the navigation or other panels.

The visual system is Grafana's stock dark theme. The project does not copy Saga styles, components,
or surface constants. Dashboard configuration sets only semantic series colors. Energy is red, its
moving average is orange, and ESS is green.

The selected experiment never changes position in the dropdown as telemetry arrives. Provisioned
dashboards avoid decorative headers and fit their primary operational content in a 1920 by 1080
browser viewport. Long logs and data tables scroll inside Grafana panels.

The Overview dashboard has three principal surfaces. Energy and ESS plots form a stacked plot
column. A single summary surface holds run progress, operational values, incident counts, and
recent allocation rows. Event activity is available in the Logs dashboard and is not duplicated
on the Overview dashboard.

The Run description dashboard uses one table for identity, parameters, hardware, and software.
Its Section, Field, and Value columns remain fixed when the selected experiment changes.

The Logs dashboard gives its remaining height to the merged event and provider log table. The Data
dashboard uses bounded panels for commands, the provider catalog, cache, and requests. Tables use
fixed column layouts and keep their headers aligned while experiment content changes.

### Overview

This dashboard gives the quick lay of the land. It contains Energy and moving-average plots, ESS and
extrema, runtime, progress, core-hour budget, hardware delivery, memory,
checkpoints, iteration timing, and incident counters.

### Logs

This dashboard shows the selected run's bounded structured event and text log in chronological
order. Level and component controls filter the view without changing retained state.

### Run description

This dashboard shows the title, optional description, reconnect UUID, run label, connection state,
registration time, parameters, hardware, library version and source identity, CUDA, driver, Julia,
and other dependency versions.

### Data

This dashboard shows the provider catalog, pending requests, cached downloads, checkpoint
correlations, temporary sample retention, and sample-feed subscription control. Catalog refresh,
artifact requests, and subscription changes are explicit Grafana actions routed through Nginx to
the broker. Nginx supplies the authenticated browser identity. The loopback broker port is not
externally reachable, so clients cannot forge that trusted proxy header.

## HTTP API

The public endpoints are listed below.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/healthz` | Return process and connection health |
| `GET` | `/api/v1/runs` | Return fixed-order compact run summaries |
| `GET` | `/api/v1/runs/{run_uuid}` | Return one reduced run |
| `POST` | `/api/v1/events` | Accept one event for registered or legacy producers |
| `POST` | `/api/v1/control/runs/{run_uuid}/catalog` | Ask a connected provider for its catalog |
| `POST` | `/api/v1/control/runs/{run_uuid}/artifacts/{artifact_id}` | Request one artifact |
| `PUT` | `/api/v1/control/runs/{run_uuid}/sample-subscription` | Change the sample feed |
| `POST` | `/api/v1/control/runs/{run_uuid}/commands/{command}` | Execute one allowlisted Grafana action |
| `GET` | `/api/v2/artifacts/{run_uuid}/{cache_id}` | Download one cached artifact |
| `WS` | `/api/v2/experiments/{run_uuid}/connect` | Maintain one provider session |

The HTTP event endpoint is available for one-way producers and tests. Registration, artifact
requests, subscriptions, and reconnect state require the WebSocket route.

## Persistence and capacity

PostgreSQL records registrations, events, logs, catalog updates, request state, cache changes, and
sample-subscription changes in one append-only JSONB journal. Startup replays it through the same
validators. Fixed run order therefore survives restart.

After each accepted mutation the broker upserts one current snapshot for the affected run. Grafana
uses snapshots for current state and reporting views over the journal for historical metrics and
logs. The reporting schema exposes typed views for progress samples, merged activity, run detail
rows, catalog items, artifact requests, and cached artifacts.

Artifact bytes live in a separate cache root and do not enter PostgreSQL. Atomic temporary
files become visible only after complete validation. Per-frame, per-run, catalog, log, chart, and
sample-retention bounds prevent an experiment from growing management memory without limit.

One broker process owns provider connections and the cache root. PostgreSQL does not make
WebSockets multi-worker safe. Multi-worker deployment still requires connection coordination and
is outside version three.

The management data remains operational rather than report evidence. Retention or later journal
compaction may discard old dashboard history after the experiment-owned output has been verified.

## Failure rules

Invalid registration closes the connection with a policy error. Invalid later frames receive an
error response and leave state unchanged. A bad binary frame closes only its request unless framing
cannot be recovered.

Disconnect state is visible in the browser. Telemetry already accepted remains visible. Pending
requests become disconnected rather than silently successful. Reconnecting preserves order,
registration, logs, catalog, and reduced telemetry.

## Acceptance

The implementation is accepted when all items below pass.

- Registration tests cover UUID validation, fixed first-seen order, metadata updates, reconnects,
  and identity conflicts.
- Protocol tests cover events, logs, catalogs, commands, binary envelopes, size and sample-shape
  checks, request completion, and sample retention.
- HTTP and WebSocket tests cover authentication, live state, provider replacement, control
  endpoints, commands, downloads, disconnects, and restart replay.
- PostgreSQL tests cover schema creation, append and replay order, snapshot upserts, typed reporting
  views, and read-only Grafana permissions.
- The demo provider keeps several concurrent WebSockets open, emits different update cadences,
  responds to catalog and artifact requests, and streams bounded sample frames on subscription.
- Grafana provisioning loads the PostgreSQL data source and all four dashboards without manual UI
  edits.
- A browser check confirms stable run ordering, one-second updates, fixed Run description columns,
  red Energy, a 1920 by 1080 Overview without document scrolling, and working authenticated Data
  actions.
- The Rocky Linux deployment uses native packages, systemd, loopback-only internal services, and a
  persistent JSC Cloud volume.
- Existing user changes outside dashboard scope remain untouched.
