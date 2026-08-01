#!/usr/bin/env python3
"""Serve the observability experiment broker and HTTP API."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import hmac
import json
import os
from pathlib import Path
import sys
from typing import Any
from urllib.parse import urlencode
import uuid

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, Response
import uvicorn

try:
    from .persistence import PostgresJournal
    from .protocol import (
        DashboardStore,
        EventConflict,
        EventError,
        PersistenceError,
        StoreCapacityError,
        utc_timestamp,
        validate_registration_message,
    )
    from .runtime import ArtifactCache, ConnectionManager, ManagementRuntime
except ImportError:
    from persistence import PostgresJournal  # type: ignore
    from protocol import (  # type: ignore
        DashboardStore,
        EventConflict,
        EventError,
        PersistenceError,
        StoreCapacityError,
        utc_timestamp,
        validate_registration_message,
    )
    from runtime import (  # type: ignore
        ArtifactCache,
        ConnectionManager,
        ManagementRuntime,
    )


DEFAULT_STATE_FILE = Path("var/state.jsonl")
DEFAULT_CACHE_ROOT = Path("var/artifacts")
MAX_HTTP_BODY_BYTES = 256 * 1024
DEFAULT_MAX_ARTIFACT_BYTES = 256 * 1024 * 1024
REGISTRATION_TIMEOUT_SECONDS = 10.0

DASHBOARD_UIDS = (
    "run-overview",
    "run-logs",
)
DEFAULT_DASHBOARD_UID = "run-overview"
DASHBOARD_MINIMUM_WINDOW_MINUTES = 10
FORWARDED_PREFIX_CHARACTERS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789/_-."
)


@dataclass
class DashboardApplication:
    server: FastAPI
    store: DashboardStore
    connections: ConnectionManager
    artifacts: ArtifactCache
    runtime: ManagementRuntime
    ingest_token: str | None
    control_token: str | None
    trusted_proxy_header: str | None
    journal: Any | None


def strict_json_loads(payload: bytes | str) -> Any:
    def reject_constant(value: str) -> None:
        raise ValueError(f"invalid JSON number {value}")

    if isinstance(payload, bytes):
        payload = payload.decode("utf-8")
    return json.loads(payload, parse_constant=reject_constant)


def _authorized(
    expected: str | None,
    authorization: str | None,
    query_token: str | None = None,
) -> bool:
    if expected is None:
        return True
    supplied = ""
    if authorization and authorization.startswith("Bearer "):
        supplied = authorization[len("Bearer ") :]
    elif query_token is not None:
        supplied = query_token
    return bool(supplied) and hmac.compare_digest(supplied, expected)


def _control_authorized(
    *,
    expected_token: str | None,
    authorization: str | None,
    trusted_proxy_header: str | None,
    request: Request,
) -> bool:
    if trusted_proxy_header is not None:
        proxy_user = request.headers.get(trusted_proxy_header)
        if proxy_user is not None and proxy_user.strip():
            return True
    if expected_token is not None:
        return _authorized(expected_token, authorization)
    return trusted_proxy_header is None


def _epoch_milliseconds(timestamp: str | None) -> int | None:
    if not timestamp:
        return None
    text = f"{timestamp[:-1]}+00:00" if timestamp.endswith("Z") else timestamp
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def _data_start_milliseconds(summaries: list[dict[str, Any]]) -> int | None:
    starts = []
    for summary in summaries:
        milliseconds = _epoch_milliseconds(summary.get("started_at"))
        if milliseconds is not None:
            starts.append(milliseconds)
    return min(starts) if starts else None


def _relative_window_from(
    start_milliseconds: int | None,
    now_milliseconds: float,
) -> str:
    """Return a dateMath ``from`` that spans everything since the data started.

    The value stays relative deliberately. An absolute start would freeze the
    window at whatever the data start was when the page opened, so a dashboard
    left on a screen would keep showing the window of a cycle that has since
    been cleared and restarted. A relative window is re-evaluated on every
    refresh, so it follows a reset without anyone reloading the tab.
    """
    if start_milliseconds is None:
        return f"now-{DASHBOARD_MINIMUM_WINDOW_MINUTES}m"
    age_minutes = (now_milliseconds - start_milliseconds) / 60_000.0
    minutes = max(DASHBOARD_MINIMUM_WINDOW_MINUTES, int(age_minutes) + 1)
    return f"now-{minutes}m"


def _forwarded_prefix(request: Request) -> str:
    """Return the mount prefix a front proxy reports, or an empty string.

    Grafana is reachable both at the site root and under a Jupyter
    ``/proxy/8080`` prefix, so a redirect has to stay inside whichever mount
    the request arrived through. The value is attacker-supplied, so only
    same-origin absolute paths are accepted.
    """
    prefix = (request.headers.get("x-forwarded-prefix") or "").rstrip("/")
    if not prefix or not prefix.startswith("/") or prefix.startswith("//"):
        return ""
    if ".." in prefix:
        return ""
    if any(character not in FORWARDED_PREFIX_CHARACTERS for character in prefix):
        return ""
    return prefix


def _dashboard_redirect(
    *,
    uid: str,
    request: Request,
    summaries: list[dict[str, Any]],
    journal: Any | None = None,
) -> Response:
    """Redirect to a dashboard whose time range starts where the data starts.

    Grafana resolves ``time.from`` with ``dateMath`` alone, so a dashboard
    cannot express "the first event" on its own. The broker sizes the window to
    the age of the earliest run it can see instead. The journal is asked first,
    because it shares a source with the panels and therefore also reflects a
    truncation that the in-memory store has not seen.
    """
    start = None
    if journal is not None and hasattr(journal, "data_start_milliseconds"):
        start = journal.data_start_milliseconds()
    if start is None:
        start = _data_start_milliseconds(summaries)
    time_from = _relative_window_from(
        start,
        datetime.now(timezone.utc).timestamp() * 1000.0,
    )
    parameters = [
        (key, value)
        for key, value in request.query_params.multi_items()
        if key not in ("from", "to")
    ]
    parameters.append(("from", time_from))
    parameters.append(("to", "now"))
    target = f"{_forwarded_prefix(request)}/d/{uid}/{uid}?{urlencode(parameters)}"
    return Response(
        status_code=302,
        headers={"Location": target, "Cache-Control": "no-store"},
    )


def _error_status(error: Exception) -> int:
    if isinstance(error, EventConflict):
        return 409
    if isinstance(error, StoreCapacityError):
        return 429
    if isinstance(error, PersistenceError):
        return 503
    return 400


def _error_response(error: Exception) -> JSONResponse:
    status = _error_status(error)
    return JSONResponse(
        status_code=status,
        content={"error": str(error), "status": status},
    )


def _unauthorized_control_response() -> JSONResponse:
    return JSONResponse(
        status_code=401,
        content={
            "error": "control authentication is missing or invalid",
            "status": 401,
        },
    )


async def _provider_text_message(
    application: DashboardApplication,
    run_uuid: str,
    raw: Any,
) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        raise EventError("provider text frame must be an object")
    message_type = raw.get("type")
    if message_type == "event":
        if set(raw) != {"type", "event"}:
            raise EventError("event provider frame has invalid fields")
        run, duplicate = application.store.ingest(
            raw["event"],
            bound_uuid=run_uuid,
        )
        return {
            "type": "accepted",
            "stream": "event",
            "sequence": run.last_sequence,
            "duplicate": duplicate,
        }
    if message_type == "log":
        run, duplicate = application.store.ingest_log(run_uuid, raw)
        return {
            "type": "accepted",
            "stream": "log",
            "sequence": run.last_log_sequence,
            "duplicate": duplicate,
        }
    if message_type == "catalog":
        run, duplicate = application.store.ingest_catalog(run_uuid, raw)
        return {
            "type": "accepted",
            "stream": "catalog",
            "revision": run.catalog_revision,
            "duplicate": duplicate,
        }
    if message_type == "artifact.unavailable":
        request = application.runtime.unavailable(run_uuid, raw)
        return {
            "type": "accepted",
            "stream": "artifact",
            "request_id": request["request_id"],
            "status": request["status"],
        }
    if message_type == "pong":
        if set(raw) - {"type", "command_id", "timestamp"}:
            raise EventError("pong provider frame has invalid fields")
        return None
    raise EventError("provider text frame type is not supported")


def create_application(
    *,
    state_file: Path | None = None,
    journal: Any | None = None,
    cache_root: Path = DEFAULT_CACHE_ROOT,
    ingest_token: str | None = None,
    control_token: str | None = None,
    trusted_proxy_header: str | None = None,
    max_runs: int = 32,
    max_points: int = 4_000,
    max_logs: int = 2_000,
    max_artifact_bytes: int = DEFAULT_MAX_ARTIFACT_BYTES,
    registration_timeout: float = REGISTRATION_TIMEOUT_SECONDS,
) -> DashboardApplication:
    store = DashboardStore(
        state_file=state_file,
        journal=journal,
        max_runs=max_runs,
        max_points=max_points,
        max_logs=max_logs,
    )
    connections = ConnectionManager(store)
    artifacts = ArtifactCache(
        store=store,
        cache_root=cache_root,
        max_payload_bytes=max_artifact_bytes,
    )
    runtime = ManagementRuntime(
        store=store,
        connections=connections,
        artifacts=artifacts,
    )

    @asynccontextmanager
    async def lifespan(_api: FastAPI):
        yield
        if journal is not None and hasattr(journal, "close"):
            journal.close()

    api = FastAPI(
        title="Run observatory broker",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )

    @api.middleware("http")
    async def security_headers(request: Request, call_next: Any) -> Response:
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["X-Frame-Options"] = "DENY"
        return response

    @api.get("/")
    async def service_root() -> dict[str, Any]:
        return {
            "service": "run-observatory-broker",
            "presentation": "grafana",
            "health": "/healthz",
        }

    @api.api_route("/home", methods=["GET", "HEAD"])
    async def dashboard_home(request: Request) -> Response:
        return _dashboard_redirect(
            uid=DEFAULT_DASHBOARD_UID,
            request=request,
            summaries=store.summaries(),
            journal=journal,
        )

    @api.api_route("/view/{uid}", methods=["GET", "HEAD"])
    async def dashboard_view(uid: str, request: Request) -> Response:
        if uid not in DASHBOARD_UIDS:
            return JSONResponse(
                status_code=404,
                content={"error": "dashboard was not found", "status": 404},
            )
        return _dashboard_redirect(
            uid=uid,
            request=request,
            summaries=store.summaries(),
            journal=journal,
        )

    @api.get("/healthz")
    async def health() -> Response:
        database_connected = (
            journal.health()
            if journal is not None and hasattr(journal, "health")
            else None
        )
        healthy = database_connected is not False
        if journal is not None:
            backend = f"fastapi-{getattr(journal, 'backend_name', 'journal')}"
        elif state_file is not None:
            backend = "fastapi-jsonl"
        else:
            backend = "fastapi-memory"
        return JSONResponse(
            status_code=200 if healthy else 503,
            content={
                "status": "ok" if healthy else "degraded",
                "revision": store.revision,
                "runs": len(store.runs),
                "connected_experiments": connections.connected_count(),
                "backend": backend,
                "database_connected": database_connected,
            },
        )

    @api.get("/api/v1/runs")
    async def runs(request: Request) -> Response:
        etag = f'"runs-{store.revision}"'
        if request.headers.get("if-none-match") == etag:
            return Response(status_code=304, headers={"ETag": etag})
        return JSONResponse(
            {"revision": store.revision, "runs": store.summaries()},
            headers={"ETag": etag, "Cache-Control": "no-store"},
        )

    @api.get("/api/v1/runs/{identifier}")
    async def run(identifier: str, request: Request) -> Response:
        state = store.public_state(identifier)
        if state is None:
            return JSONResponse(
                status_code=404,
                content={"error": "run was not found", "status": 404},
            )
        etag = f'"run-{state["revision"]}"'
        if request.headers.get("if-none-match") == etag:
            return Response(status_code=304, headers={"ETag": etag})
        return JSONResponse(
            state,
            headers={"ETag": etag, "Cache-Control": "no-store"},
        )

    @api.post("/api/v1/events")
    async def ingest_event(request: Request) -> Response:
        if not _authorized(
            ingest_token,
            request.headers.get("authorization"),
        ):
            return JSONResponse(
                status_code=401,
                content={
                    "error": "ingest token is missing or invalid",
                    "status": 401,
                },
            )
        content_type = request.headers.get("content-type", "")
        if content_type.split(";", 1)[0].strip().lower() != "application/json":
            return _error_response(EventError("Content-Type must be application/json"))
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                if int(content_length) > MAX_HTTP_BODY_BYTES:
                    raise EventError("request body exceeds the configured limit")
            except ValueError:
                return _error_response(
                    EventError("Content-Length must be an integer")
                )
            except EventError as error:
                return _error_response(error)
        payload = await request.body()
        if not payload or len(payload) > MAX_HTTP_BODY_BYTES:
            return _error_response(
                EventError("request body size is outside the accepted range")
            )
        # Parsing and ingestion need separate blocks: the store's errors all
        # descend from EventError, which is a ValueError, so folding them into
        # the parse handler reports every rejected event as malformed JSON and
        # leaves the real reason invisible to the provider.
        try:
            raw = strict_json_loads(payload)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            return _error_response(EventError("request body is not valid JSON"))
        try:
            reduced_run, duplicate = store.ingest(raw)
        except (
            EventConflict,
            StoreCapacityError,
            PersistenceError,
            EventError,
        ) as error:
            return _error_response(error)
        return JSONResponse(
            status_code=200 if duplicate else 201,
            content={
                "accepted": True,
                "duplicate": duplicate,
                "revision": store.revision,
                "run_uuid": reduced_run.run_uuid,
                "run_id": reduced_run.run_id,
                "sequence": reduced_run.last_sequence,
            },
        )

    def control_allowed(request: Request) -> bool:
        return _control_authorized(
            expected_token=control_token,
            authorization=request.headers.get("authorization"),
            trusted_proxy_header=trusted_proxy_header,
            request=request,
        )

    @api.post("/api/v1/control/forget-runs")
    async def forget_runs(request: Request) -> Response:
        # Deliberately not control_allowed(): Caddy stamps the trusted proxy
        # header on every public /broker request, so accepting that shortcut
        # would let any visitor clear the run list. This one needs the token.
        if control_token is None or not _authorized(
            control_token,
            request.headers.get("authorization"),
        ):
            return _unauthorized_control_response()
        return JSONResponse(
            {
                "accepted": True,
                "forgotten": store.forget_runs(),
                "revision": store.revision,
            }
        )

    @api.post("/api/v1/control/runs/{run_uuid}/catalog")
    async def request_catalog(run_uuid: str, request: Request) -> Response:
        if not control_allowed(request):
            return _unauthorized_control_response()
        try:
            command = runtime.request_catalog(run_uuid)
        except (EventConflict, EventError, PersistenceError) as error:
            return _error_response(error)
        return JSONResponse({"accepted": True, "command": command})

    @api.post(
        "/api/v1/control/runs/{run_uuid}/artifacts/{artifact_id}"
    )
    async def request_artifact(
        run_uuid: str,
        artifact_id: str,
        request: Request,
    ) -> Response:
        if not control_allowed(request):
            return _unauthorized_control_response()
        try:
            artifact_request = runtime.request_artifact(run_uuid, artifact_id)
        except (EventConflict, EventError, PersistenceError) as error:
            return _error_response(error)
        return JSONResponse(
            status_code=202,
            content={"accepted": True, "request": artifact_request},
        )

    @api.put("/api/v1/control/runs/{run_uuid}/sample-subscription")
    async def set_sample_subscription(
        run_uuid: str,
        request: Request,
    ) -> Response:
        if not control_allowed(request):
            return _unauthorized_control_response()
        try:
            raw = strict_json_loads(await request.body())
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
            return _error_response(EventError("request body is not valid JSON"))
        try:
            if not isinstance(raw, dict) or set(raw) != {"enabled"}:
                raise EventError(
                    "sample subscription body must contain only enabled"
                )
            state = runtime.set_sample_subscription(
                run_uuid,
                enabled=raw["enabled"],
            )
        except (EventConflict, PersistenceError, EventError) as error:
            return _error_response(error)
        return JSONResponse({"accepted": True, "sample_subscription": state})

    @api.post("/api/v1/control/runs/{run_uuid}/commands/{command}")
    async def run_dashboard_command(
        run_uuid: str,
        command: str,
        request: Request,
    ) -> Response:
        if not control_allowed(request):
            return _unauthorized_control_response()
        try:
            if command == "refresh-catalog":
                result = runtime.request_catalog(run_uuid)
            elif command == "samples-on":
                result = runtime.set_sample_subscription(run_uuid, enabled=True)
            elif command == "samples-off":
                result = runtime.set_sample_subscription(run_uuid, enabled=False)
            else:
                raise EventError("dashboard command is not supported")
        except (EventConflict, EventError, PersistenceError) as error:
            return _error_response(error)
        return JSONResponse({"accepted": True, "result": result})

    @api.get("/api/v2/artifacts/{run_uuid}/{cache_id}")
    async def download_artifact(run_uuid: str, cache_id: str) -> Response:
        try:
            item, path = artifacts.locate(run_uuid, cache_id)
        except EventConflict:
            return JSONResponse(
                status_code=404,
                content={"error": "cached artifact was not found", "status": 404},
            )
        return FileResponse(
            path,
            media_type=item["content_type"],
            filename=f"{item['artifact_id']}-{item['cache_id']}{path.suffix}",
            headers={
                "Cache-Control": "private, no-store",
                "X-Artifact-SHA256": item["sha256"],
            },
        )

    application_holder: dict[str, DashboardApplication] = {}

    @api.websocket("/api/v2/experiments/{run_uuid}/connect")
    async def provider_connection(websocket: WebSocket, run_uuid: str) -> None:
        if not _authorized(
            ingest_token,
            websocket.headers.get("authorization"),
            websocket.query_params.get("token"),
        ):
            await websocket.close(code=1008, reason="ingest token is invalid")
            return
        await websocket.accept()
        connection_id: str | None = None
        canonical_uuid: str | None = None
        disconnect_reason = "provider disconnected"
        try:
            try:
                first = await asyncio.wait_for(
                    websocket.receive(),
                    timeout=registration_timeout,
                )
            except TimeoutError as error:
                raise EventError("provider registration timed out") from error
            if first.get("type") == "websocket.disconnect":
                return
            text = first.get("text")
            if text is None or len(text.encode("utf-8")) > MAX_HTTP_BODY_BYTES:
                raise EventError("first provider frame must be bounded JSON text")
            try:
                registration = validate_registration_message(
                    strict_json_loads(text)
                )
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
                raise EventError("provider registration is not valid JSON") from error
            try:
                canonical_uuid = str(uuid.UUID(run_uuid))
            except ValueError as error:
                raise EventError("WebSocket path run UUID is invalid") from error
            if registration["run_uuid"] != canonical_uuid:
                raise EventConflict(
                    "WebSocket path UUID does not match provider registration"
                )
            reduced_run, reconnect = store.register(registration)
            connection = await connections.attach(canonical_uuid, websocket)
            connection_id = connection.connection_id
            resume = store.connection_resume(canonical_uuid)
            await connections.send_message(
                canonical_uuid,
                {
                    "type": "registered",
                    "protocol_version": 2,
                    "connection_id": connection_id,
                    "reconnect": reconnect,
                    "display_order": reduced_run.display_order,
                    **resume,
                },
            )

            while True:
                incoming = await websocket.receive()
                if incoming.get("type") == "websocket.disconnect":
                    disconnect_reason = "provider disconnected"
                    break
                try:
                    if incoming.get("text") is not None:
                        raw_text = incoming["text"]
                        if len(raw_text.encode("utf-8")) > MAX_HTTP_BODY_BYTES:
                            raise EventError("provider text frame is too large")
                        try:
                            raw_message = strict_json_loads(raw_text)
                        except (
                            json.JSONDecodeError,
                            UnicodeDecodeError,
                            ValueError,
                        ) as error:
                            raise EventError(
                                "provider text frame is not valid JSON"
                            ) from error
                        response = await _provider_text_message(
                            application_holder["application"],
                            canonical_uuid,
                            raw_message,
                        )
                    elif incoming.get("bytes") is not None:
                        item = await asyncio.to_thread(
                            artifacts.accept_frame,
                            canonical_uuid,
                            incoming["bytes"],
                        )
                        response = {
                            "type": "accepted",
                            "stream": "artifact",
                            "request_id": item["request_id"],
                            "artifact_id": item["artifact_id"],
                            "cache_id": item["cache_id"],
                            "sha256": item["sha256"],
                        }
                    else:
                        raise EventError("provider frame is empty")
                    if response is not None:
                        await connections.send_message(
                            canonical_uuid,
                            response,
                        )
                except (
                    EventConflict,
                    EventError,
                    OSError,
                    PersistenceError,
                    StoreCapacityError,
                ) as error:
                    await connections.send_message(
                        canonical_uuid,
                        {
                            "type": "error",
                            "error": str(error),
                            "timestamp": utc_timestamp(),
                        },
                    )
        except WebSocketDisconnect:
            disconnect_reason = "provider disconnected"
        except (
            EventConflict,
            EventError,
            PersistenceError,
            StoreCapacityError,
        ) as error:
            disconnect_reason = str(error)
            try:
                await websocket.send_json(
                    {
                        "type": "error",
                        "error": str(error),
                        "timestamp": utc_timestamp(),
                    }
                )
                await websocket.close(code=1008, reason="registration rejected")
            except Exception:
                pass
        finally:
            if canonical_uuid is not None and connection_id is not None:
                await connections.detach(
                    canonical_uuid,
                    connection_id,
                    reason=disconnect_reason,
                )

    application = DashboardApplication(
        server=api,
        store=store,
        connections=connections,
        artifacts=artifacts,
        runtime=runtime,
        ingest_token=ingest_token,
        control_token=control_token,
        trusted_proxy_header=trusted_proxy_header,
        journal=journal,
    )
    application_holder["application"] = application
    api.state.observability = application
    return application


def create_default_server() -> FastAPI:
    database_url = os.environ.get("OBSERVABILITY_DATABASE_URL") or None
    journal = PostgresJournal(database_url) if database_url is not None else None
    state_file = None if journal is not None else DEFAULT_STATE_FILE
    return create_application(
        state_file=state_file,
        journal=journal,
        ingest_token=os.environ.get("OBSERVABILITY_INGEST_TOKEN") or None,
        control_token=os.environ.get("OBSERVABILITY_CONTROL_TOKEN") or None,
        trusted_proxy_header=(
            os.environ.get("OBSERVABILITY_TRUSTED_PROXY_HEADER") or None
        ),
    ).server


def parser() -> argparse.ArgumentParser:
    argument_parser = argparse.ArgumentParser(
        description="Serve the experiment observability broker."
    )
    argument_parser.add_argument("--bind", default="127.0.0.1")
    argument_parser.add_argument("--port", type=int, default=8765)
    argument_parser.add_argument(
        "--state-file",
        type=Path,
        default=None,
        help="JSON Lines fallback when PostgreSQL is not configured",
    )
    argument_parser.add_argument(
        "--cache-root",
        type=Path,
        default=DEFAULT_CACHE_ROOT,
        help="artifact transfer cache",
    )
    argument_parser.add_argument(
        "--no-persistence",
        action="store_true",
        help="keep reduced state in memory only",
    )
    argument_parser.add_argument("--max-runs", type=int, default=32)
    argument_parser.add_argument("--max-points", type=int, default=4_000)
    argument_parser.add_argument("--max-logs", type=int, default=2_000)
    argument_parser.add_argument(
        "--max-artifact-mib",
        type=int,
        default=256,
        help="maximum bytes in one artifact frame",
    )
    argument_parser.add_argument(
        "--access-log",
        action="store_true",
        help="enable Uvicorn request logging",
    )
    return argument_parser


def main() -> None:
    argument_parser = parser()
    args = argument_parser.parse_args()
    if not 0 <= args.port <= 65_535:
        argument_parser.error("--port must be from 0 through 65535")
    if args.max_runs < 1:
        argument_parser.error("--max-runs must be positive")
    if args.max_points < 2:
        argument_parser.error("--max-points must be at least two")
    if args.max_logs < 1:
        argument_parser.error("--max-logs must be positive")
    max_artifact_bytes = args.max_artifact_mib * 1024 * 1024
    if max_artifact_bytes < 4_194_304:
        argument_parser.error("--max-artifact-mib must be at least four")

    database_url = os.environ.get("OBSERVABILITY_DATABASE_URL") or None
    if args.no_persistence and (database_url is not None or args.state_file is not None):
        argument_parser.error(
            "--no-persistence cannot be combined with database or state-file persistence"
        )
    if database_url is not None and args.state_file is not None:
        argument_parser.error(
            "--state-file cannot be combined with OBSERVABILITY_DATABASE_URL"
        )

    journal = None
    state_file = None
    if not args.no_persistence:
        if database_url is not None:
            try:
                journal = PostgresJournal(database_url)
            except Exception as error:
                raise SystemExit(
                    f"[server] PostgreSQL startup failed  {error}"
                ) from error
        else:
            state_file = args.state_file or DEFAULT_STATE_FILE

    try:
        application = create_application(
            state_file=state_file,
            journal=journal,
            cache_root=args.cache_root,
            ingest_token=os.environ.get("OBSERVABILITY_INGEST_TOKEN") or None,
            control_token=os.environ.get("OBSERVABILITY_CONTROL_TOKEN") or None,
            trusted_proxy_header=(
                os.environ.get("OBSERVABILITY_TRUSTED_PROXY_HEADER") or None
            ),
            max_runs=args.max_runs,
            max_points=args.max_points,
            max_logs=args.max_logs,
            max_artifact_bytes=max_artifact_bytes,
        )
    except (OSError, PersistenceError, ValueError) as error:
        raise SystemExit(f"[server] startup failed  {error}") from error

    print(f"[server] listening on http://{args.bind}:{args.port}/", flush=True)
    print("[server] provider WebSockets and control API are enabled", flush=True)
    if journal is not None:
        print("[server] persistence backend  PostgreSQL", flush=True)
    elif state_file is not None:
        print(f"[server] fallback state cache  {state_file}", flush=True)
    else:
        print("[server] reduced-state persistence is disabled", flush=True)
    print(f"[server] artifact cache  {args.cache_root}", flush=True)

    try:
        uvicorn.run(
            application.server,
            host=args.bind,
            port=args.port,
            access_log=args.access_log,
            log_level="info",
            ws_max_size=max_artifact_bytes + 64 * 1024 + 4,
            workers=1,
        )
    except KeyboardInterrupt:
        sys.stderr.write("[server] stopping\n")


if __name__ == "__main__":
    main()
