#!/usr/bin/env python3
"""Run persistent synthetic experiment providers against the observability broker."""

from __future__ import annotations

import argparse
import asyncio
from collections import deque
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import random
import re
from typing import Any, TextIO
import uuid

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

try:
    from .protocol import encode_binary_frame, utc_timestamp
except ImportError:
    from protocol import encode_binary_frame, utc_timestamp  # type: ignore


DEFAULT_URL = "ws://127.0.0.1:8765"
SAMPLE_SHAPE = [4096, 32, 32]
SAMPLE_BYTES = math.prod(SAMPLE_SHAPE)
SESSION_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,23}$")
RUN_PRESETS = [
    {
        "slug": "jupiter-l32d7",
        "title": "Jupiter L32 D7 async pipeline",
        "description": "Staleness and throughput qualification on the GH200 pipeline.",
        "system": "JUPITER Booster",
        "host": "jupiter-demo",
        "cpu": "Arm Neoverse V2",
        "accelerator": "GH200",
        "nodes": 8,
        "gpus_per_node": 4,
        "peak": 2144.0,
        "memory": 96.0,
        "budget": 80_000.0,
        "age_hours": 41.25,
        "energy_start": -0.18,
        "energy_gain": 0.72,
        "iteration_seconds": 330.0,
        "interval_factor": 1.0,
        "lattice": [32, 32],
        "bond_dimension": 7,
        "cuda": "13.0",
    },
    {
        "slug": "a100-l16d12",
        "title": "A100 L16 D12 recovery study",
        "description": "Memory-pressure recovery and optimizer telemetry.",
        "system": "JURECA-DC",
        "host": "jureca-demo",
        "cpu": "AMD EPYC 7742",
        "accelerator": "A100 40GB",
        "nodes": 1,
        "gpus_per_node": 4,
        "peak": 78.0,
        "memory": 40.0,
        "budget": 12_000.0,
        "age_hours": 7.8,
        "energy_start": -0.12,
        "energy_gain": 0.56,
        "iteration_seconds": 610.0,
        "interval_factor": 1.55,
        "lattice": [16, 16],
        "bond_dimension": 12,
        "cuda": "12.9",
    },
    {
        "slug": "h100-l32d7",
        "title": "H100 L32 D7 throughput panel",
        "description": "Multi-node delivery and sample-throughput characterization.",
        "system": "Remote H100 cluster",
        "host": "h100-demo",
        "cpu": "AMD EPYC 9654",
        "accelerator": "H100 SXM",
        "nodes": 2,
        "gpus_per_node": 8,
        "peak": 989.0,
        "memory": 80.0,
        "budget": 24_000.0,
        "age_hours": 16.4,
        "energy_start": -0.24,
        "energy_gain": 0.64,
        "iteration_seconds": 205.0,
        "interval_factor": 0.68,
        "lattice": [32, 32],
        "bond_dimension": 7,
        "cuda": "12.8",
    },
    {
        "slug": "cpu-exact-l4",
        "title": "CPU L4 exactness control",
        "description": "Small independent exactness control without accelerator work.",
        "system": "JURECA-DC",
        "host": "cpu-demo",
        "cpu": "AMD EPYC 7742",
        "accelerator": "CPU only",
        "nodes": 1,
        "gpus_per_node": 0,
        "peak": 0.0,
        "memory": 0.0,
        "budget": 4_000.0,
        "age_hours": 3.2,
        "energy_start": -0.2,
        "energy_gain": 0.48,
        "iteration_seconds": 95.0,
        "interval_factor": 0.82,
        "lattice": [4, 4],
        "bond_dimension": 2,
        "cuda": "",
    },
]


def iso_timestamp(moment: datetime | None = None) -> str:
    return (
        (moment or datetime.now(timezone.utc))
        .astimezone(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def clamp(value: float, minimum: float, maximum: float) -> float:
    return min(maximum, max(minimum, value))


def phase_name(progress: float) -> str:
    if progress < 0.18:
        return "Double-layer environment"
    if progress < 0.48:
        return "Sampling and reweighting"
    if progress < 0.76:
        return "Energy and derivatives"
    return "minSR direction"


class RecordSink:
    def __init__(self, path: Path | None) -> None:
        self.stream: TextIO | None = None
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            self.stream = path.open("a", encoding="utf-8")

    def record(self, run_uuid: str, message: dict[str, Any]) -> None:
        if self.stream is None:
            return
        self.stream.write(
            json.dumps(
                {
                    "run_uuid": run_uuid,
                    "provider_message": message,
                },
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            )
        )
        self.stream.write("\n")
        self.stream.flush()

    def close(self) -> None:
        if self.stream is not None:
            self.stream.close()
            self.stream = None


class SyntheticProvider:
    def __init__(
        self,
        *,
        index: int,
        preset: dict[str, Any],
        session: str,
        server_url: str,
        token: str | None,
        total_iterations: int,
        interval: float,
        rng: random.Random,
        sink: RecordSink,
        sample_retention: int = 3,
    ) -> None:
        self.index = index
        self.preset = preset
        self.session = session
        self.server_url = server_url.rstrip("/")
        self.token = token
        self.total_iterations = total_iterations
        self.interval = interval
        self.rng = rng
        self.sink = sink
        self.sample_retention = sample_retention
        self.run_id = f"{session}-{index + 1}-{preset['slug']}"
        self.run_uuid = str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"qnpeps-dashboard-demo:{self.run_id}",
            )
        )
        self.allocation_id = f"{self.run_id}-main"
        self.websocket: ClientConnection | None = None
        self.listener: asyncio.Task[None] | None = None
        self.send_lock = asyncio.Lock()
        self.acknowledgement = asyncio.Condition()
        self.event_sequence = 0
        self.log_sequence = 0
        self.catalog_revision = 0
        self.accepted_event_sequence = 0
        self.accepted_log_sequence = 0
        self.accepted_catalog_revision = 0
        self.iteration = 0
        self.energy_window: deque[float] = deque(maxlen=21)
        self.sample_feed_enabled = False
        self.artifacts: dict[str, tuple[dict[str, Any], bytes]] = {}
        self.sample_artifact_ids: deque[str] = deque()
        self.initialized = False
        self.finished = False

    @property
    def registration(self) -> dict[str, Any]:
        return {
            "type": "register",
            "protocol_version": 2,
            "run_uuid": self.run_uuid,
            "run_id": self.run_id,
            "registration": {
                "title": self.preset["title"],
                "description": self.preset["description"],
                "parameters": {
                    "lattice": self.preset["lattice"],
                    "bond_dimension": self.preset["bond_dimension"],
                    "samples_per_iteration": 4096,
                    "expected_iterations": self.total_iterations,
                    "seed": self.rng.randrange(2**31),
                    "mode": "synthetic",
                },
                "hardware": {
                    "system": self.preset["system"],
                    "hostname": self.preset["host"],
                    "scheduler": "Slurm",
                    "nodes": self.preset["nodes"],
                    "cpu": self.preset["cpu"],
                    "gpu_model": self.preset["accelerator"],
                    "gpus_per_node": self.preset["gpus_per_node"],
                    "gpu_memory_gib": self.preset["memory"],
                },
                "software": {
                    "library_name": "cuQuantumNaturalfPEPS",
                    "library_version": "0.1.0-demo",
                    "library_git_sha": "3430c10e-demo",
                    "cuda": self.preset["cuda"],
                    "julia": "1.11.5",
                    "driver": "580.65",
                    "dependencies": {
                        "CUDA.jl": "5.8.2",
                        "QuantumNaturalfPEPS": "development",
                    },
                },
                "sample_retention_iterations": self.sample_retention,
            },
        }

    async def connect(self) -> None:
        headers = (
            {"Authorization": f"Bearer {self.token}"}
            if self.token is not None
            else None
        )
        uri = (
            f"{self.server_url}/api/v2/experiments/"
            f"{self.run_uuid}/connect"
        )
        self.websocket = await connect(
            uri,
            additional_headers=headers,
            max_size=16 * 1024 * 1024,
            open_timeout=10,
            close_timeout=3,
        )
        await self._send_json(self.registration)
        raw_response = await asyncio.wait_for(self.websocket.recv(), timeout=10)
        if not isinstance(raw_response, str):
            raise RuntimeError("dashboard registration response was not JSON text")
        response = json.loads(raw_response)
        if response.get("type") != "registered":
            raise RuntimeError(f"dashboard registration failed  {response}")
        self.event_sequence = response.get("last_event_sequence") or 0
        self.log_sequence = response.get("last_log_sequence") or 0
        self.catalog_revision = response.get("catalog_revision") or 0
        self.accepted_event_sequence = self.event_sequence
        self.accepted_log_sequence = self.log_sequence
        self.accepted_catalog_revision = self.catalog_revision
        self.listener = asyncio.create_task(
            self._listen(),
            name=f"demo-listener-{self.run_id}",
        )
        print(
            f"[provider] connected {self.run_id}  UUID {self.run_uuid}",
            flush=True,
        )

    async def close(self) -> None:
        if self.listener is not None:
            self.listener.cancel()
            try:
                await self.listener
            except asyncio.CancelledError:
                pass
            self.listener = None
        if self.websocket is not None:
            await self.websocket.close()
            self.websocket = None

    async def _send_json(self, message: dict[str, Any]) -> None:
        if self.websocket is None:
            raise RuntimeError("provider is not connected")
        self.sink.record(self.run_uuid, message)
        encoded = json.dumps(
            message,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        async with self.send_lock:
            await self.websocket.send(encoded)

    async def _send_binary(
        self,
        descriptor: dict[str, Any],
        payload: bytes,
        *,
        request_id: str | None,
    ) -> None:
        if self.websocket is None:
            raise RuntimeError("provider is not connected")
        header = {
            "type": "artifact.data",
            "request_id": request_id,
            "artifact_id": descriptor["artifact_id"],
            "kind": descriptor["kind"],
            "label": descriptor["label"],
            "encoding": descriptor["encoding"],
            "content_type": descriptor["content_type"],
            "size_bytes": descriptor["size_bytes"],
            "temporary": descriptor["temporary"],
        }
        for name in ("iteration", "shape", "dtype"):
            if name in descriptor:
                header[name] = descriptor[name]
        frame = encode_binary_frame(header, payload)
        async with self.send_lock:
            await self.websocket.send(frame)

    async def _listen(self) -> None:
        assert self.websocket is not None
        try:
            async for incoming in self.websocket:
                if not isinstance(incoming, str):
                    continue
                message = json.loads(incoming)
                message_type = message.get("type")
                if message_type == "request.catalog":
                    await self.send_catalog()
                elif message_type == "request.artifact":
                    await self._serve_artifact(message)
                elif message_type == "subscribe.samples":
                    self.sample_feed_enabled = bool(message.get("enabled"))
                    await self.send_log(
                        "dashboard",
                        (
                            "Sample feed enabled by management service"
                            if self.sample_feed_enabled
                            else "Sample feed disabled by management service"
                        ),
                    )
                elif message_type == "ping":
                    await self._send_json(
                        {
                            "type": "pong",
                            "command_id": message.get("command_id"),
                            "timestamp": utc_timestamp(),
                        }
                    )
                elif message_type == "accepted":
                    async with self.acknowledgement:
                        stream = message.get("stream")
                        if stream == "event":
                            self.accepted_event_sequence = max(
                                self.accepted_event_sequence,
                                message.get("sequence") or 0,
                            )
                        elif stream == "log":
                            self.accepted_log_sequence = max(
                                self.accepted_log_sequence,
                                message.get("sequence") or 0,
                            )
                        elif stream == "catalog":
                            self.accepted_catalog_revision = max(
                                self.accepted_catalog_revision,
                                message.get("revision") or 0,
                            )
                        self.acknowledgement.notify_all()
                elif message_type == "error":
                    print(
                        f"[provider] {self.run_id} server error  {message.get('error')}",
                        flush=True,
                    )
        except ConnectionClosed:
            if not self.finished:
                print(
                    f"[provider] {self.run_id} connection closed",
                    flush=True,
                )

    async def wait_for_delivery(self, timeout: float = 10.0) -> None:
        async def delivered() -> None:
            async with self.acknowledgement:
                await self.acknowledgement.wait_for(
                    lambda: (
                        self.accepted_event_sequence >= self.event_sequence
                        and self.accepted_log_sequence >= self.log_sequence
                        and self.accepted_catalog_revision >= self.catalog_revision
                    )
                )

        await asyncio.wait_for(delivered(), timeout=timeout)

    async def send_event(
        self,
        event_type: str,
        component: str,
        data: dict[str, Any],
        *,
        timestamp: datetime | None = None,
        level: str = "info",
        iteration: int | None = None,
        allocation_id: str | None = None,
    ) -> None:
        self.event_sequence += 1
        event: dict[str, Any] = {
            "schema_version": 1,
            "run_id": self.run_id,
            "sequence": self.event_sequence,
            "timestamp": iso_timestamp(timestamp),
            "type": event_type,
            "component": component,
            "level": level,
            "tags": {
                "system": self.preset["system"].lower().replace(" ", "-"),
                "workload": self.preset["slug"],
            },
            "data": data,
        }
        if iteration is not None:
            event["iteration"] = iteration
        if allocation_id is not None:
            event["allocation_id"] = allocation_id
        await self._send_json({"type": "event", "event": event})

    async def send_log(
        self,
        component: str,
        message: str,
        *,
        level: str = "info",
        iteration: int | None = None,
    ) -> None:
        self.log_sequence += 1
        entry: dict[str, Any] = {
            "timestamp": utc_timestamp(),
            "level": level,
            "component": component,
            "message": message,
        }
        if iteration is not None:
            entry["iteration"] = iteration
        await self._send_json(
            {
                "type": "log",
                "sequence": self.log_sequence,
                "entry": entry,
            }
        )

    async def send_catalog(self) -> None:
        self.catalog_revision += 1
        await self._send_json(
            {
                "type": "catalog",
                "revision": self.catalog_revision,
                "artifacts": [
                    descriptor
                    for descriptor, _payload in self.artifacts.values()
                ],
            }
        )

    async def _serve_artifact(self, message: dict[str, Any]) -> None:
        artifact_id = message.get("artifact_id")
        request_id = message.get("request_id")
        artifact = self.artifacts.get(artifact_id)
        if artifact is None:
            await self._send_json(
                {
                    "type": "artifact.unavailable",
                    "request_id": request_id,
                    "error": "artifact expired or is no longer available",
                }
            )
            return
        descriptor, payload = artifact
        await self._send_binary(
            descriptor,
            payload,
            request_id=request_id,
        )

    def _add_artifact(
        self,
        *,
        artifact_id: str,
        kind: str,
        label: str,
        payload: bytes,
        content_type: str,
        encoding: str,
        temporary: bool,
        iteration: int | None = None,
        checkpoint_id: str | None = None,
        shape: list[int] | None = None,
        dtype: str | None = None,
    ) -> dict[str, Any]:
        descriptor: dict[str, Any] = {
            "artifact_id": artifact_id,
            "kind": kind,
            "label": label,
            "size_bytes": len(payload),
            "content_type": content_type,
            "encoding": encoding,
            "temporary": temporary,
        }
        if iteration is not None:
            descriptor["iteration"] = iteration
        if checkpoint_id is not None:
            descriptor["checkpoint_id"] = checkpoint_id
        if shape is not None:
            descriptor["shape"] = shape
        if dtype is not None:
            descriptor["dtype"] = dtype
        self.artifacts[artifact_id] = (descriptor, payload)
        return descriptor

    def _add_checkpoint_artifacts(self, iteration: int) -> None:
        checkpoint_id = f"iteration-{iteration}"
        peps_id = f"peps-{iteration}"
        dle_id = f"dle-{iteration}"
        peps_payload = json.dumps(
            {
                "kind": "PEPS",
                "iteration": iteration,
                "lattice": self.preset["lattice"],
                "bond_dimension": self.preset["bond_dimension"],
                "demo": True,
            },
            sort_keys=True,
        ).encode("utf-8")
        dle_payload = json.dumps(
            {
                "kind": "double-layer environment",
                "iteration": iteration,
                "chi": self.preset["bond_dimension"],
                "demo": True,
            },
            sort_keys=True,
        ).encode("utf-8")
        self._add_artifact(
            artifact_id=peps_id,
            kind="peps",
            label=f"PEPS checkpoint {iteration}",
            payload=peps_payload,
            content_type="application/json",
            encoding="json",
            temporary=False,
            iteration=iteration,
            checkpoint_id=checkpoint_id,
        )
        self._add_artifact(
            artifact_id=dle_id,
            kind="double_layer_environment",
            label=f"Double-layer environment {iteration}",
            payload=dle_payload,
            content_type="application/json",
            encoding="json",
            temporary=False,
            iteration=iteration,
            checkpoint_id=checkpoint_id,
        )

    async def initialize(self) -> None:
        if self.initialized:
            return
        self.initialized = True
        now = datetime.now(timezone.utc)
        started = now - timedelta(hours=self.preset["age_hours"])
        compile_end = started + timedelta(minutes=7, seconds=37)
        capacity_end = started + timedelta(hours=self.preset["age_hours"] * 0.38)
        recovery_start = capacity_end + timedelta(minutes=11)

        self._add_checkpoint_artifacts(0)
        self._add_artifact(
            artifact_id="full-log",
            kind="log",
            label="Provider startup log",
            payload=(
                f"{iso_timestamp(started)} experiment initialized\n"
                f"{iso_timestamp(compile_end)} compilation completed\n"
            ).encode("utf-8"),
            content_type="text/plain",
            encoding="text",
            temporary=False,
        )
        await self.send_catalog()
        await self.send_event(
            "run.started",
            "demo",
            {
                "title": self.preset["title"],
                "expected_iterations": self.total_iterations,
                "core_hour_budget": self.preset["budget"],
                "metadata": {
                    "lattice": self.preset["lattice"],
                    "bond_dimension": self.preset["bond_dimension"],
                    "mode": "synthetic",
                },
            },
            timestamp=started,
        )
        await self.send_event(
            "allocation.started",
            "scheduler",
            {
                "note": "Compilation and initial checks",
                "nodes": self.preset["nodes"],
                "gpus_per_node": self.preset["gpus_per_node"],
                "accelerator": self.preset["accelerator"],
                "peak_fp32_tflops": self.preset["peak"],
            },
            timestamp=started,
            allocation_id=f"{self.run_id}-compile",
        )
        await self.send_event(
            "allocation.finished",
            "scheduler",
            {
                "outcome": "completed",
                "note": "Compilation and initial checks",
                "core_hours": self.preset["budget"] * 0.075,
            },
            timestamp=compile_end,
            allocation_id=f"{self.run_id}-compile",
        )
        await self.send_event(
            "allocation.started",
            "scheduler",
            {
                "note": "Capacity sweep",
                "nodes": self.preset["nodes"],
                "gpus_per_node": self.preset["gpus_per_node"],
                "accelerator": self.preset["accelerator"],
                "peak_fp32_tflops": self.preset["peak"],
            },
            timestamp=compile_end,
            allocation_id=f"{self.run_id}-capacity",
        )
        await self.send_event(
            "allocation.finished",
            "scheduler",
            {
                "outcome": "failed",
                "note": "Stopped after memory pressure",
                "core_hours": self.preset["budget"] * 0.185,
            },
            timestamp=capacity_end,
            level="error",
            allocation_id=f"{self.run_id}-capacity",
        )
        await self.send_event(
            "incident.recorded",
            "runtime",
            {
                "category": "crash",
                "count": 1,
                "duration_seconds": 3_940.0,
                "note": "Allocation stopped after memory pressure",
            },
            timestamp=capacity_end,
            level="error",
        )
        await self.send_event(
            "allocation.started",
            "scheduler",
            {
                "note": "Main optimizer trajectory",
                "nodes": self.preset["nodes"],
                "gpus_per_node": self.preset["gpus_per_node"],
                "accelerator": self.preset["accelerator"],
                "peak_fp32_tflops": self.preset["peak"],
            },
            timestamp=recovery_start,
            allocation_id=self.allocation_id,
        )
        await self.send_log(
            "optimizer",
            "Experiment initialization complete and main trajectory started",
        )

    def _progress_values(self) -> dict[str, Any]:
        progress = self.iteration / self.total_iterations
        energy = (
            self.preset["energy_start"]
            - self.preset["energy_gain"] * (1 - math.exp(-4.2 * progress))
            + 0.055 * math.exp(-2.2 * progress) * math.sin(self.iteration * 0.31)
            + self.rng.gauss(0, 0.007 * (1.1 - 0.7 * progress))
        )
        self.energy_window.append(energy)
        moving_average = sum(self.energy_window) / len(self.energy_window)
        ess = clamp(
            61
            + 23 * math.sin(self.iteration * 0.14 + self.index * 0.8)
            + 13 * math.sin(self.iteration * 0.047 + 1.4)
            + self.rng.gauss(0, 2.4),
            2.5,
            96.5,
        )
        slow_wave = 1.65 if 0.36 <= progress <= 0.47 else 1.0
        fast_wave = 0.72 if 0.72 <= progress <= 0.88 else 1.0
        iteration_seconds = (
            self.preset["iteration_seconds"]
            * slow_wave
            * fast_wave
            * self.rng.uniform(0.82, 1.18)
        )
        tpp_percent = clamp(
            21.5 + 7.8 * math.sin(self.iteration * 0.09) + self.rng.gauss(0, 1.2),
            6.0,
            38.0,
        )
        memory_total = self.preset["memory"]
        memory_used = (
            clamp(
                memory_total
                * (0.58 + 0.19 * math.sin(self.iteration * 0.055 + self.index)),
                0,
                memory_total,
            )
            if memory_total
            else 0.0
        )
        return {
            "iteration_seconds": iteration_seconds,
            "energy": energy,
            "energy_moving_average": moving_average,
            "ess_percent": ess,
            "gpu_tflops": self.preset["peak"] * tpp_percent / 100,
            "gpu_tpp_percent": tpp_percent,
            "gpu_memory_used_gib": memory_used,
            "gpu_memory_total_gib": memory_total,
            "throughput": 4096.0 / max(iteration_seconds, 1),
            "throughput_unit": "samples/s",
            "eta_seconds": iteration_seconds
            * max(0, self.total_iterations - self.iteration),
            "phase": phase_name(progress),
        }

    async def advance(self) -> None:
        self.iteration += 1
        values = self._progress_values()
        await self.send_event(
            "progress.sample",
            "optimizer",
            values,
            iteration=self.iteration,
            allocation_id=self.allocation_id,
        )
        await self.send_log(
            "optimizer",
            (
                f"Completed iteration {self.iteration} with "
                f"ESS {values['ess_percent']:.2f} percent"
            ),
            iteration=self.iteration,
        )

        sample_id = f"samples-{self.iteration}"
        sample_value = (self.iteration + self.index) % 2
        sample_payload = bytes([sample_value]) * SAMPLE_BYTES
        descriptor = self._add_artifact(
            artifact_id=sample_id,
            kind="samples",
            label=f"Samples from iteration {self.iteration}",
            payload=sample_payload,
            content_type="application/octet-stream",
            encoding="raw",
            temporary=True,
            iteration=self.iteration,
            shape=SAMPLE_SHAPE,
            dtype="u8",
        )
        self.sample_artifact_ids.append(sample_id)
        while len(self.sample_artifact_ids) > self.sample_retention:
            expired = self.sample_artifact_ids.popleft()
            self.artifacts.pop(expired, None)

        checkpoint_interval = max(3, self.total_iterations // 6)
        if (
            self.iteration % checkpoint_interval == 0
            or self.iteration == self.total_iterations
        ):
            self._add_checkpoint_artifacts(self.iteration)
            await self.send_event(
                "checkpoint.saved",
                "checkpoint",
                {"note": "PEPS and double-layer environment saved"},
                iteration=self.iteration,
                allocation_id=self.allocation_id,
            )
            await self.send_log(
                "checkpoint",
                "Saved PEPS and double-layer environment checkpoints",
                iteration=self.iteration,
            )

        await self.send_catalog()
        if self.sample_feed_enabled:
            await self._send_binary(
                descriptor,
                sample_payload,
                request_id=None,
            )

        progress = self.iteration / self.total_iterations
        if progress >= 0.43 and self.iteration == math.ceil(
            self.total_iterations * 0.43
        ):
            await self.send_event(
                "incident.recorded",
                "numerics",
                {
                    "category": "numerical_error",
                    "count": 3 + self.index,
                    "note": "Non-finite trial rows recovered",
                },
                level="warning",
                iteration=self.iteration,
                allocation_id=self.allocation_id,
            )
        if progress >= 0.68 and self.iteration == math.ceil(
            self.total_iterations * 0.68
        ):
            await self.send_event(
                "incident.recorded",
                "runtime",
                {
                    "category": "stall",
                    "count": 1,
                    "duration_seconds": 83.0 + self.index * 17.0,
                    "note": "Checkpoint flush delayed progress",
                },
                level="warning",
                iteration=self.iteration,
                allocation_id=self.allocation_id,
            )

    async def run(self, *, linger: float) -> None:
        await self.initialize()
        while self.iteration < self.total_iterations:
            await self.advance()
            report_interval = max(1, self.total_iterations // 10)
            if self.iteration == 1 or self.iteration % report_interval == 0:
                print(
                    f"[provider] {self.run_id} iteration "
                    f"{self.iteration}/{self.total_iterations}",
                    flush=True,
                )
            if self.iteration < self.total_iterations and self.interval > 0:
                progress = self.iteration / self.total_iterations
                phase_factor = 1.7 if 0.36 <= progress <= 0.47 else 1.0
                if 0.72 <= progress <= 0.88:
                    phase_factor = 0.62
                await asyncio.sleep(
                    self.interval
                    * self.preset["interval_factor"]
                    * phase_factor
                    * self.rng.uniform(0.72, 1.28)
                )

        await self.send_event(
            "allocation.finished",
            "scheduler",
            {
                "outcome": "completed",
                "note": "Main optimizer trajectory",
                "core_hours": self.preset["budget"] * 0.04,
            },
            allocation_id=self.allocation_id,
        )
        await self.send_event(
            "run.finished",
            "optimizer",
            {
                "outcome": "completed",
                "note": "Synthetic trajectory completed",
            },
        )
        await self.send_log(
            "optimizer",
            "Synthetic trajectory completed and provider is awaiting data requests",
        )
        await self.wait_for_delivery()
        self.finished = True
        print(f"[provider] {self.run_id} completed", flush=True)
        if linger > 0:
            await asyncio.sleep(linger)


async def run_demo(
    *,
    server_url: str,
    token: str | None,
    run_count: int,
    total_iterations: int,
    interval: float,
    seed: int,
    session: str,
    linger: float,
    event_log: Path | None,
) -> list[SyntheticProvider]:
    sink = RecordSink(event_log)
    providers = [
        SyntheticProvider(
            index=index,
            preset=RUN_PRESETS[index % len(RUN_PRESETS)],
            session=session,
            server_url=server_url,
            token=token,
            total_iterations=total_iterations,
            interval=interval,
            rng=random.Random(seed + index * 10_003),
            sink=sink,
        )
        for index in range(run_count)
    ]
    try:
        for provider in providers:
            await provider.connect()
        await asyncio.gather(
            *(provider.run(linger=linger) for provider in providers)
        )
        return providers
    finally:
        await asyncio.gather(
            *(provider.close() for provider in providers),
            return_exceptions=True,
        )
        sink.close()


def parser() -> argparse.ArgumentParser:
    argument_parser = argparse.ArgumentParser(
        description="Run persistent synthetic experiment providers."
    )
    argument_parser.add_argument("--url", default=DEFAULT_URL)
    argument_parser.add_argument("--runs", type=int, default=3)
    argument_parser.add_argument("--iterations", type=int, default=120)
    argument_parser.add_argument(
        "--interval",
        type=float,
        default=0.35,
        help="base seconds between updates for the first run",
    )
    argument_parser.add_argument("--seed", type=int, default=20260724)
    argument_parser.add_argument(
        "--session",
        help="portable run namespace used to derive reconnect UUIDs",
    )
    argument_parser.add_argument(
        "--linger",
        type=float,
        default=30.0,
        help="seconds to remain connected after the final iteration",
    )
    argument_parser.add_argument("--event-log", type=Path)
    return argument_parser


def main() -> None:
    argument_parser = parser()
    args = argument_parser.parse_args()
    if not 1 <= args.runs <= 10:
        argument_parser.error("--runs must be from one through ten")
    if args.iterations < 1:
        argument_parser.error("--iterations must be positive")
    if args.interval < 0:
        argument_parser.error("--interval must not be negative")
    if args.linger < 0:
        argument_parser.error("--linger must not be negative")
    session = args.session or datetime.now().strftime("demo-%H%M%S")
    if not SESSION_PATTERN.fullmatch(session):
        argument_parser.error("--session must be a short portable identifier")

    server_url = args.url
    if server_url.startswith("http://"):
        server_url = "ws://" + server_url[len("http://") :]
    elif server_url.startswith("https://"):
        server_url = "wss://" + server_url[len("https://") :]
    if not server_url.startswith(("ws://", "wss://")):
        argument_parser.error("--url must use ws, wss, http, or https")
    token = os.environ.get("OBSERVABILITY_INGEST_TOKEN") or None
    try:
        asyncio.run(
            run_demo(
                server_url=server_url,
                token=token,
                run_count=args.runs,
                total_iterations=args.iterations,
                interval=args.interval,
                seed=args.seed,
                session=session,
                linger=args.linger,
                event_log=args.event_log,
            )
        )
    except (ConnectionClosed, OSError, RuntimeError, TimeoutError) as error:
        raise SystemExit(f"[provider] failed  {error}") from error


if __name__ == "__main__":
    main()
