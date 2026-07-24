#!/usr/bin/env python3
"""Manage persistent experiment sessions and the bounded artifact cache."""

from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
from threading import RLock
from typing import Any
import uuid

from fastapi import WebSocket

try:
    from .protocol import (
        DashboardStore,
        EventConflict,
        EventError,
        decode_binary_frame,
        utc_timestamp,
    )
except ImportError:
    from protocol import (  # type: ignore
        DashboardStore,
        EventConflict,
        EventError,
        decode_binary_frame,
        utc_timestamp,
    )


COMMAND_TYPES = {
    "request.catalog",
    "request.artifact",
    "subscribe.samples",
    "ping",
}


@dataclass
class ProviderConnection:
    run_uuid: str
    connection_id: str
    websocket: WebSocket
    loop: asyncio.AbstractEventLoop
    outbox: asyncio.Queue[dict[str, Any]]
    sender_task: asyncio.Task[None] | None = None


class ConnectionManager:
    """Own exactly one authoritative WebSocket session per experiment UUID."""

    def __init__(self, store: DashboardStore) -> None:
        self.store = store
        self._connections: dict[str, ProviderConnection] = {}
        self._lock = RLock()

    async def attach(
        self,
        run_uuid: str,
        websocket: WebSocket,
    ) -> ProviderConnection:
        connection_id = str(uuid.uuid4())
        loop = asyncio.get_running_loop()
        outbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        placeholder = ProviderConnection(
            run_uuid=run_uuid,
            connection_id=connection_id,
            websocket=websocket,
            loop=loop,
            outbox=outbox,
        )
        placeholder.sender_task = asyncio.create_task(
            self._sender(placeholder),
            name=f"observability-sender-{run_uuid}",
        )

        with self._lock:
            previous = self._connections.get(run_uuid)
            self.store.set_connected(
                run_uuid,
                connection_id=connection_id,
                connected_at=utc_timestamp(),
            )
            self._connections[run_uuid] = placeholder

        if previous is not None:
            await self._retire(
                previous,
                close_code=4001,
                reason="replaced by a newer connection",
            )
        return placeholder

    async def _sender(self, connection: ProviderConnection) -> None:
        try:
            while True:
                message = await connection.outbox.get()
                await connection.websocket.send_json(message)
        except asyncio.CancelledError:
            raise
        except Exception:
            with self._lock:
                current = self._connections.get(connection.run_uuid)
                if current is connection:
                    del self._connections[connection.run_uuid]
                    authoritative = True
                else:
                    authoritative = False
            if authoritative:
                self.store.set_disconnected(
                    connection.run_uuid,
                    connection_id=connection.connection_id,
                    reason="provider send failed",
                )
            try:
                await connection.websocket.close(code=1011)
            except Exception:
                pass

    async def _retire(
        self,
        connection: ProviderConnection,
        *,
        close_code: int,
        reason: str,
    ) -> None:
        sender_task = connection.sender_task
        if sender_task is not None and not sender_task.done():
            sender_task.cancel()
            try:
                await sender_task
            except asyncio.CancelledError:
                pass
        try:
            await connection.websocket.close(code=close_code, reason=reason)
        except Exception:
            pass

    async def detach(
        self,
        run_uuid: str,
        connection_id: str,
        *,
        reason: str,
    ) -> None:
        with self._lock:
            connection = self._connections.get(run_uuid)
            if connection is not None and connection.connection_id == connection_id:
                del self._connections[run_uuid]
                authoritative = True
            else:
                connection = None
                authoritative = False
        sender_task = connection.sender_task if connection is not None else None
        if sender_task is not None and not sender_task.done():
            sender_task.cancel()
            try:
                await sender_task
            except asyncio.CancelledError:
                pass
        if authoritative:
            self.store.set_disconnected(
                run_uuid,
                connection_id=connection_id,
                reason=reason,
            )

    def _current(self, run_uuid: str) -> ProviderConnection:
        with self._lock:
            connection = self._connections.get(run_uuid)
        if connection is None:
            raise EventConflict("experiment provider is disconnected")
        return connection

    async def send_message(
        self,
        run_uuid: str,
        message: dict[str, Any],
    ) -> str:
        connection = self._current(run_uuid)
        await connection.outbox.put(deepcopy(message))
        return connection.connection_id

    def send_command(self, run_uuid: str, command: dict[str, Any]) -> str:
        self._validate_command(command)
        connection = self._current(run_uuid)
        connection.loop.call_soon_threadsafe(
            connection.outbox.put_nowait,
            deepcopy(command),
        )
        return connection.connection_id

    @staticmethod
    def _validate_command(command: Any) -> None:
        if not isinstance(command, dict) or command.get("type") not in COMMAND_TYPES:
            raise EventError("server command type is not supported")
        try:
            json.dumps(command, allow_nan=False)
        except (TypeError, ValueError) as error:
            raise EventError("server command is not valid JSON") from error

    def connected_count(self) -> int:
        with self._lock:
            return len(self._connections)

    def is_current(self, run_uuid: str, connection_id: str) -> bool:
        with self._lock:
            connection = self._connections.get(run_uuid)
            return (
                connection is not None
                and connection.connection_id == connection_id
            )


class ArtifactCache:
    """Validate, atomically store, expose, and trim provider artifact frames."""

    def __init__(
        self,
        *,
        store: DashboardStore,
        cache_root: Path,
        max_payload_bytes: int,
    ) -> None:
        if max_payload_bytes < 4_194_304:
            raise ValueError("artifact payload limit must fit one standard sample frame")
        self.store = store
        self.cache_root = cache_root
        self.max_payload_bytes = max_payload_bytes
        self.cache_root.mkdir(parents=True, exist_ok=True)
        self._resolved_root = self.cache_root.resolve()
        self._lock = RLock()

    def accept_frame(self, run_uuid: str, frame: bytes) -> dict[str, Any]:
        header, payload = decode_binary_frame(
            frame,
            max_payload_bytes=self.max_payload_bytes,
        )
        self._validate_against_run(run_uuid, header)

        cache_id = str(uuid.uuid4())
        extension = self._extension(header)
        filename = f"{cache_id}-{header['artifact_id']}.{extension}"
        relative_path = Path(run_uuid) / filename
        final_path = self._safe_path(relative_path)
        temporary_path = final_path.with_name(
            f".{final_path.name}.{uuid.uuid4()}.part"
        )
        checksum = hashlib.sha256(payload).hexdigest()
        item = {
            "cache_id": cache_id,
            "request_id": header["request_id"],
            "artifact_id": header["artifact_id"],
            "kind": header["kind"],
            "label": header["label"],
            "size_bytes": header["size_bytes"],
            "content_type": header["content_type"],
            "encoding": header["encoding"],
            "temporary": header["temporary"],
            "relative_path": relative_path.as_posix(),
            "sha256": checksum,
            "received_at": utc_timestamp(),
        }
        for name in ("iteration", "shape", "dtype"):
            if name in header:
                item[name] = deepcopy(header[name])

        with self._lock:
            final_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                with temporary_path.open("xb") as stream:
                    stream.write(payload)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary_path, final_path)
                self.store.record_cached_artifact(run_uuid, item)
            except Exception:
                temporary_path.unlink(missing_ok=True)
                final_path.unlink(missing_ok=True)
                raise
            self._trim_temporary_samples(run_uuid)
        return deepcopy(item)

    def _validate_against_run(
        self,
        run_uuid: str,
        header: dict[str, Any],
    ) -> None:
        state = self.store.public_state(run_uuid)
        if state is None:
            raise EventConflict("run was not found")
        request_id = header["request_id"]
        if request_id is None:
            subscription = state["sample_subscription"]
            if header["kind"] != "samples" or not subscription["enabled"]:
                raise EventConflict("unsolicited artifact is not an active sample feed")
            return

        request = next(
            (
                item
                for item in state["requests"]
                if item["request_id"] == request_id
            ),
            None,
        )
        if request is None:
            raise EventConflict("binary response has no matching request")
        if request["status"] not in {"queued", "sent"}:
            raise EventConflict("artifact request already has a terminal response")
        if request["artifact_id"] != header["artifact_id"]:
            raise EventConflict("binary response artifact does not match its request")
        descriptor = next(
            (
                item
                for item in state["catalog"]["artifacts"]
                if item["artifact_id"] == header["artifact_id"]
            ),
            None,
        )
        if descriptor is None:
            raise EventConflict("requested artifact left the current catalog")
        for name in (
            "kind",
            "size_bytes",
            "content_type",
            "encoding",
            "iteration",
            "shape",
            "dtype",
        ):
            if descriptor.get(name) != header.get(name):
                raise EventConflict(
                    f"binary response {name} does not match the catalog"
                )

    def _safe_path(self, relative_path: Path) -> Path:
        candidate = (self.cache_root / relative_path).resolve()
        if candidate == self._resolved_root or self._resolved_root not in candidate.parents:
            raise EventError("artifact cache path escaped its root")
        return candidate

    @staticmethod
    def _extension(header: dict[str, Any]) -> str:
        content_type = header["content_type"].split(";", 1)[0].lower()
        by_content_type = {
            "application/json": "json",
            "application/x-hdf5": "h5",
            "application/zip": "zip",
            "text/plain": "txt",
        }
        if content_type in by_content_type:
            return by_content_type[content_type]
        encoding = header["encoding"].lower()
        if encoding in {"raw", "binary"}:
            return "bin"
        return encoding if encoding.isalnum() and len(encoding) <= 12 else "bin"

    def _trim_temporary_samples(self, run_uuid: str) -> None:
        state = self.store.public_state(run_uuid)
        if state is None:
            return
        retention = state["sample_subscription"]["retention_iterations"]
        samples = [
            item
            for item in state["cached_artifacts"]
            if item["kind"] == "samples"
            and item["temporary"]
            and item.get("iteration") is not None
        ]
        kept_iterations = sorted(
            {item["iteration"] for item in samples},
            reverse=True,
        )[:retention]
        for item in samples:
            if item["iteration"] not in kept_iterations:
                self._safe_path(Path(item["relative_path"])).unlink(missing_ok=True)
                self.store.remove_cached_artifact(run_uuid, item["cache_id"])

    def locate(
        self,
        run_uuid: str,
        cache_id: str,
    ) -> tuple[dict[str, Any], Path]:
        state = self.store.public_state(run_uuid)
        if state is None:
            raise EventConflict("run was not found")
        item = next(
            (
                candidate
                for candidate in state["cached_artifacts"]
                if candidate["cache_id"] == cache_id
            ),
            None,
        )
        if item is None:
            raise EventConflict("cached artifact was not found")
        path = self._safe_path(Path(item["relative_path"]))
        if not path.is_file() or path.stat().st_size != item["size_bytes"]:
            raise EventConflict("cached artifact file is unavailable")
        return item, path


class ManagementRuntime:
    """Translate dashboard actions into bounded provider commands."""

    def __init__(
        self,
        *,
        store: DashboardStore,
        connections: ConnectionManager,
        artifacts: ArtifactCache,
    ) -> None:
        self.store = store
        self.connections = connections
        self.artifacts = artifacts

    def request_catalog(self, run_uuid: str) -> dict[str, Any]:
        command = {
            "type": "request.catalog",
            "command_id": str(uuid.uuid4()),
        }
        self.connections.send_command(run_uuid, command)
        return command

    def request_artifact(
        self,
        run_uuid: str,
        artifact_id: str,
    ) -> dict[str, Any]:
        request = self.store.create_artifact_request(run_uuid, artifact_id)
        command = {
            "type": "request.artifact",
            "request_id": request["request_id"],
            "artifact_id": artifact_id,
        }
        try:
            self.connections.send_command(run_uuid, command)
        except Exception as error:
            self.store.update_request(
                run_uuid,
                request["request_id"],
                status="disconnected",
                error=str(error),
            )
            raise
        return self.store.update_request(
            run_uuid,
            request["request_id"],
            status="sent",
        )

    def set_sample_subscription(
        self,
        run_uuid: str,
        *,
        enabled: bool,
    ) -> dict[str, Any]:
        state = self.store.public_state(run_uuid)
        if state is None:
            raise EventConflict("run was not found")
        retention = state["sample_subscription"]["retention_iterations"]
        command = {
            "type": "subscribe.samples",
            "command_id": str(uuid.uuid4()),
            "enabled": enabled,
            "retention_iterations": retention,
        }
        self.connections.send_command(run_uuid, command)
        return self.store.set_sample_subscription(
            run_uuid,
            enabled=enabled,
            retention_iterations=retention,
        )

    def unavailable(
        self,
        run_uuid: str,
        raw: Any,
    ) -> dict[str, Any]:
        if not isinstance(raw, dict) or set(raw) != {
            "type",
            "request_id",
            "error",
        }:
            raise EventError("artifact unavailable frame has invalid fields")
        if raw.get("type") != "artifact.unavailable":
            raise EventError("artifact unavailable frame type is invalid")
        try:
            request_id = str(uuid.UUID(raw.get("request_id")))
        except (AttributeError, TypeError, ValueError) as error:
            raise EventError("artifact unavailable request_id must be a UUID") from error
        message = raw.get("error")
        if not isinstance(message, str) or not message.strip() or len(message) > 1_024:
            raise EventError("artifact unavailable error is invalid")
        return self.store.update_request(
            run_uuid,
            request_id,
            status="unavailable",
            error=message,
        )

    def ping(self, run_uuid: str) -> dict[str, Any]:
        command = {
            "type": "ping",
            "command_id": str(uuid.uuid4()),
            "timestamp": utc_timestamp(),
        }
        self.connections.send_command(run_uuid, command)
        return command
