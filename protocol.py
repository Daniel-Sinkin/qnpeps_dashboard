#!/usr/bin/env python3
"""Validate observability events and reduce them into bounded dashboard state."""

from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import struct
from threading import RLock
from typing import Any
import uuid


SCHEMA_VERSION = 1
LEVELS = {"trace", "debug", "info", "warning", "error", "critical"}
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,95}$")
EVENT_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_-]*(?:\.[a-z][a-z0-9_-]*)+$")
MAX_SEQUENCE = 2**63 - 1
MAX_ITERATION = 10**12
MAX_TEXT_LENGTH = 512
MAX_TAGS = 24
MAX_DATA_FIELDS = 64
MAX_JSON_DEPTH = 6
MAX_JSON_ITEMS = 256
PROVIDER_PROTOCOL_VERSION = 2
MAX_LOG_MESSAGE_LENGTH = 8_192
MAX_CATALOG_ITEMS = 512
MAX_BINARY_HEADER_BYTES = 64 * 1024
MAX_ARRAY_DIMENSION = 10**7
ARTIFACT_KINDS = {
    "peps",
    "double_layer_environment",
    "samples",
    "checkpoint",
    "log",
    "other",
}
REQUEST_STATUSES = {
    "queued",
    "sent",
    "cached",
    "unavailable",
    "failed",
    "disconnected",
}
SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")

ENVELOPE_FIELDS = {
    "schema_version",
    "run_id",
    "sequence",
    "timestamp",
    "type",
    "component",
    "level",
    "iteration",
    "allocation_id",
    "tags",
    "data",
}
REQUIRED_ENVELOPE_FIELDS = {
    "schema_version",
    "run_id",
    "sequence",
    "timestamp",
    "type",
    "component",
    "level",
    "data",
}

KNOWN_DATA_FIELDS = {
    "run.started": {
        "title",
        "expected_iterations",
        "core_hour_budget",
        "metadata",
    },
    "allocation.started": {
        "note",
        "nodes",
        "gpus_per_node",
        "accelerator",
        "peak_fp32_tflops",
    },
    "allocation.finished": {"outcome", "note", "core_hours"},
    "progress.sample": {
        "iteration_seconds",
        "energy",
        "energy_moving_average",
        "ess_percent",
        "gpu_tflops",
        "gpu_tpp_percent",
        "gpu_memory_used_gib",
        "gpu_memory_total_gib",
        "throughput",
        "throughput_unit",
        "eta_seconds",
        "phase",
    },
    "checkpoint.saved": {"note"},
    "incident.recorded": {"category", "count", "duration_seconds", "note"},
    "heartbeat": {"phase", "status", "note"},
    "run.finished": {"outcome", "note"},
}


class EventError(ValueError):
    """Raised when an event does not satisfy the public protocol."""


class EventConflict(EventError):
    """Raised when an event conflicts with established run ordering or state."""


class StoreCapacityError(EventError):
    """Raised when accepting another run would exceed the configured bound."""


class PersistenceError(EventError):
    """Raised when the restartable display cache cannot be updated."""


def _integer(
    value: Any,
    field_name: str,
    minimum: int = 0,
    maximum: int = MAX_SEQUENCE,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise EventError(f"{field_name} must be an integer")
    if not minimum <= value <= maximum:
        raise EventError(f"{field_name} is outside the accepted range")
    return value


def _number(
    value: Any,
    field_name: str,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise EventError(f"{field_name} must be a number")
    try:
        number = float(value)
    except (OverflowError, ValueError) as error:
        raise EventError(f"{field_name} must be finite") from error
    if not math.isfinite(number):
        raise EventError(f"{field_name} must be finite")
    if minimum is not None and number < minimum:
        raise EventError(f"{field_name} is below the accepted range")
    if maximum is not None and number > maximum:
        raise EventError(f"{field_name} is above the accepted range")
    return number


def _text(
    value: Any,
    field_name: str,
    *,
    maximum: int = MAX_TEXT_LENGTH,
    allow_empty: bool = False,
) -> str:
    if not isinstance(value, str):
        raise EventError(f"{field_name} must be text")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise EventError(f"{field_name} must be valid Unicode text") from error
    if len(value) > maximum or (not allow_empty and not value.strip()):
        raise EventError(f"{field_name} has an invalid length")
    return value


def _identifier(value: Any, field_name: str) -> str:
    text = _text(value, field_name, maximum=96)
    if not IDENTIFIER_PATTERN.fullmatch(text):
        raise EventError(f"{field_name} must be a portable identifier")
    return text


def _timestamp(value: Any) -> str:
    text = _text(value, "timestamp", maximum=64)
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError as error:
        raise EventError("timestamp must use RFC 3339 syntax") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise EventError("timestamp must include a timezone")
    return text


def _validate_json_tree(value: Any, field_name: str, depth: int = 0) -> None:
    if depth > MAX_JSON_DEPTH:
        raise EventError(f"{field_name} exceeds the nesting limit")
    if value is None or isinstance(value, (str, bool)):
        if isinstance(value, str) and len(value) > MAX_TEXT_LENGTH:
            raise EventError(f"{field_name} contains oversized text")
        return
    if isinstance(value, (int, float)):
        _number(value, field_name)
        return
    if isinstance(value, list):
        if len(value) > MAX_JSON_ITEMS:
            raise EventError(f"{field_name} contains too many items")
        for index, item in enumerate(value):
            _validate_json_tree(item, f"{field_name}[{index}]", depth + 1)
        return
    if isinstance(value, dict):
        if len(value) > MAX_JSON_ITEMS:
            raise EventError(f"{field_name} contains too many fields")
        for key, item in value.items():
            _text(key, f"{field_name} key", maximum=96)
            _validate_json_tree(item, f"{field_name}.{key}", depth + 1)
        return
    raise EventError(f"{field_name} contains an unsupported JSON value")


def _reject_unknown_fields(
    value: dict[str, Any],
    allowed: set[str],
    field_name: str,
) -> None:
    unknown = sorted(set(value) - allowed)
    if unknown:
        raise EventError(f"{field_name} contains unknown field {unknown[0]}")


def _optional_text(data: dict[str, Any], name: str, maximum: int = MAX_TEXT_LENGTH) -> None:
    if name in data:
        _text(data[name], f"data.{name}", maximum=maximum, allow_empty=True)


def _validate_known_data(event_type: str, data: dict[str, Any]) -> None:
    allowed = KNOWN_DATA_FIELDS.get(event_type)
    if allowed is None:
        return
    _reject_unknown_fields(data, allowed, "data")

    if event_type == "run.started":
        _text(data.get("title"), "data.title", maximum=160)
        _integer(
            data.get("expected_iterations"),
            "data.expected_iterations",
            minimum=1,
            maximum=MAX_ITERATION,
        )
        _number(data.get("core_hour_budget"), "data.core_hour_budget", minimum=0)
        metadata = data.get("metadata", {})
        if not isinstance(metadata, dict):
            raise EventError("data.metadata must be an object")
        _validate_json_tree(metadata, "data.metadata")
        return

    if event_type == "allocation.started":
        _optional_text(data, "note", 240)
        if "nodes" in data:
            _integer(data["nodes"], "data.nodes", minimum=1, maximum=100_000)
        if "gpus_per_node" in data:
            _integer(
                data["gpus_per_node"],
                "data.gpus_per_node",
                minimum=0,
                maximum=1_024,
            )
        _optional_text(data, "accelerator", 96)
        if "peak_fp32_tflops" in data:
            _number(
                data["peak_fp32_tflops"],
                "data.peak_fp32_tflops",
                minimum=0,
            )
        return

    if event_type == "allocation.finished":
        outcome = _text(data.get("outcome"), "data.outcome", maximum=32)
        if outcome not in {"completed", "failed", "cancelled", "released"}:
            raise EventError("data.outcome is not supported")
        _optional_text(data, "note", 240)
        _number(data.get("core_hours"), "data.core_hours", minimum=0)
        return

    if event_type == "progress.sample":
        if not data:
            raise EventError("progress.sample data must not be empty")
        nonnegative = {
            "iteration_seconds",
            "gpu_tflops",
            "gpu_memory_used_gib",
            "gpu_memory_total_gib",
            "throughput",
            "eta_seconds",
        }
        percentages = {"ess_percent", "gpu_tpp_percent"}
        scalars = {"energy", "energy_moving_average"}
        for name in nonnegative:
            if name in data:
                _number(data[name], f"data.{name}", minimum=0)
        for name in percentages:
            if name in data:
                _number(data[name], f"data.{name}", minimum=0, maximum=100)
        for name in scalars:
            if name in data:
                _number(data[name], f"data.{name}")
        _optional_text(data, "throughput_unit", 48)
        _optional_text(data, "phase", 96)
        if (
            "gpu_memory_used_gib" in data
            and "gpu_memory_total_gib" in data
            and data["gpu_memory_used_gib"] > data["gpu_memory_total_gib"]
        ):
            raise EventError("GPU memory use exceeds the reported total")
        return

    if event_type == "checkpoint.saved":
        _optional_text(data, "note", 240)
        return

    if event_type == "incident.recorded":
        _identifier(data.get("category"), "data.category")
        _integer(data.get("count"), "data.count", minimum=1, maximum=10**9)
        if "duration_seconds" in data:
            _number(data["duration_seconds"], "data.duration_seconds", minimum=0)
        _optional_text(data, "note", 240)
        return

    if event_type == "heartbeat":
        _optional_text(data, "phase", 96)
        _optional_text(data, "note", 240)
        if "status" in data:
            status = _text(data["status"], "data.status", maximum=32)
            if status not in {"running", "waiting", "stalled"}:
                raise EventError("data.status is not supported")
        return

    if event_type == "run.finished":
        outcome = _text(data.get("outcome"), "data.outcome", maximum=32)
        if outcome not in {"completed", "failed", "cancelled"}:
            raise EventError("data.outcome is not supported")
        _optional_text(data, "note", 240)


def validate_event(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise EventError("event must be a JSON object")
    _reject_unknown_fields(raw, ENVELOPE_FIELDS, "event")
    missing = sorted(REQUIRED_ENVELOPE_FIELDS - set(raw))
    if missing:
        raise EventError(f"event is missing required field {missing[0]}")

    schema_version = _integer(
        raw["schema_version"],
        "schema_version",
        minimum=SCHEMA_VERSION,
        maximum=SCHEMA_VERSION,
    )
    run_id = _identifier(raw["run_id"], "run_id")
    sequence = _integer(raw["sequence"], "sequence")
    timestamp = _timestamp(raw["timestamp"])
    event_type = _text(raw["type"], "type", maximum=96)
    if event_type != "heartbeat" and not EVENT_TYPE_PATTERN.fullmatch(event_type):
        raise EventError("type must be a dotted event name")
    component = _identifier(raw["component"], "component")
    level = _text(raw["level"], "level", maximum=16)
    if level not in LEVELS:
        raise EventError("level is not supported")

    data = raw["data"]
    if not isinstance(data, dict):
        raise EventError("data must be an object")
    if len(data) > MAX_DATA_FIELDS:
        raise EventError("data contains too many fields")
    _validate_json_tree(data, "data")
    _validate_known_data(event_type, data)

    normalized: dict[str, Any] = {
        "schema_version": schema_version,
        "run_id": run_id,
        "sequence": sequence,
        "timestamp": timestamp,
        "type": event_type,
        "component": component,
        "level": level,
        "data": deepcopy(data),
    }

    if "iteration" in raw:
        normalized["iteration"] = _integer(
            raw["iteration"],
            "iteration",
            minimum=0,
            maximum=MAX_ITERATION,
        )
    if event_type in {"progress.sample", "checkpoint.saved"} and "iteration" not in normalized:
        raise EventError(f"{event_type} requires iteration")

    if "allocation_id" in raw:
        normalized["allocation_id"] = _identifier(raw["allocation_id"], "allocation_id")
    if (
        event_type in {"allocation.started", "allocation.finished"}
        and "allocation_id" not in normalized
    ):
        raise EventError(f"{event_type} requires allocation_id")

    if "tags" in raw:
        tags = raw["tags"]
        if not isinstance(tags, dict) or len(tags) > MAX_TAGS:
            raise EventError("tags must be a bounded object")
        normalized_tags: dict[str, str] = {}
        for key, value in tags.items():
            normalized_key = _identifier(key, "tag key")
            normalized_tags[normalized_key] = _text(
                value,
                f"tags.{normalized_key}",
                maximum=160,
                allow_empty=True,
            )
        normalized["tags"] = normalized_tags

    return normalized


def event_fingerprint(event: dict[str, Any]) -> str:
    canonical = json.dumps(
        event,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def _uuid_text(value: Any, field_name: str) -> str:
    text = _text(value, field_name, maximum=36)
    try:
        parsed = uuid.UUID(text)
    except ValueError as error:
        raise EventError(f"{field_name} must be a UUID") from error
    return str(parsed)


def _string_map(value: Any, field_name: str, maximum: int = 128) -> dict[str, str]:
    if not isinstance(value, dict) or len(value) > maximum:
        raise EventError(f"{field_name} must be a bounded object")
    normalized: dict[str, str] = {}
    for key, item in value.items():
        normalized_key = _text(key, f"{field_name} key", maximum=96)
        normalized[normalized_key] = _text(
            item,
            f"{field_name}.{normalized_key}",
            maximum=256,
            allow_empty=True,
        )
    return normalized


def validate_registration_message(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise EventError("registration frame must be an object")
    _reject_unknown_fields(
        raw,
        {"type", "protocol_version", "run_uuid", "run_id", "registration"},
        "registration frame",
    )
    if raw.get("type") != "register":
        raise EventError("first provider frame must be register")
    protocol_version = _integer(
        raw.get("protocol_version"),
        "protocol_version",
        minimum=PROVIDER_PROTOCOL_VERSION,
        maximum=PROVIDER_PROTOCOL_VERSION,
    )
    run_uuid = _uuid_text(raw.get("run_uuid"), "run_uuid")
    run_id = _identifier(raw.get("run_id"), "run_id")
    registration = raw.get("registration")
    if not isinstance(registration, dict):
        raise EventError("registration must be an object")
    _reject_unknown_fields(
        registration,
        {
            "title",
            "description",
            "parameters",
            "hardware",
            "software",
            "sample_retention_iterations",
        },
        "registration",
    )
    title = _text(registration.get("title"), "registration.title", maximum=160)
    description = _text(
        registration.get("description", ""),
        "registration.description",
        maximum=4_096,
        allow_empty=True,
    )
    parameters = registration.get("parameters", {})
    if not isinstance(parameters, dict):
        raise EventError("registration.parameters must be an object")
    _validate_json_tree(parameters, "registration.parameters")

    hardware = registration.get("hardware", {})
    if not isinstance(hardware, dict):
        raise EventError("registration.hardware must be an object")
    _reject_unknown_fields(
        hardware,
        {
            "system",
            "hostname",
            "scheduler",
            "nodes",
            "cpu",
            "gpu_model",
            "gpus_per_node",
            "gpu_memory_gib",
        },
        "registration.hardware",
    )
    normalized_hardware: dict[str, Any] = {}
    for name in ("system", "hostname", "scheduler", "cpu", "gpu_model"):
        if name in hardware:
            normalized_hardware[name] = _text(
                hardware[name],
                f"registration.hardware.{name}",
                maximum=160,
                allow_empty=True,
            )
    for name, maximum in (("nodes", 100_000), ("gpus_per_node", 1_024)):
        if name in hardware:
            normalized_hardware[name] = _integer(
                hardware[name],
                f"registration.hardware.{name}",
                minimum=0 if name == "gpus_per_node" else 1,
                maximum=maximum,
            )
    if "gpu_memory_gib" in hardware:
        normalized_hardware["gpu_memory_gib"] = _number(
            hardware["gpu_memory_gib"],
            "registration.hardware.gpu_memory_gib",
            minimum=0,
        )

    software = registration.get("software", {})
    if not isinstance(software, dict):
        raise EventError("registration.software must be an object")
    _reject_unknown_fields(
        software,
        {
            "library_name",
            "library_version",
            "library_git_sha",
            "cuda",
            "julia",
            "driver",
            "dependencies",
        },
        "registration.software",
    )
    normalized_software: dict[str, Any] = {}
    for name in (
        "library_name",
        "library_version",
        "library_git_sha",
        "cuda",
        "julia",
        "driver",
    ):
        if name in software:
            normalized_software[name] = _text(
                software[name],
                f"registration.software.{name}",
                maximum=256,
                allow_empty=True,
            )
    normalized_software["dependencies"] = _string_map(
        software.get("dependencies", {}),
        "registration.software.dependencies",
    )
    retention = _integer(
        registration.get("sample_retention_iterations", 3),
        "registration.sample_retention_iterations",
        minimum=1,
        maximum=64,
    )
    return {
        "type": "register",
        "protocol_version": protocol_version,
        "run_uuid": run_uuid,
        "run_id": run_id,
        "registration": {
            "title": title,
            "description": description,
            "parameters": deepcopy(parameters),
            "hardware": normalized_hardware,
            "software": normalized_software,
            "sample_retention_iterations": retention,
        },
    }


def validate_log_entry(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise EventError("log frame must be an object")
    _reject_unknown_fields(raw, {"type", "sequence", "entry"}, "log frame")
    if raw.get("type") != "log":
        raise EventError("log frame type is invalid")
    sequence = _integer(raw.get("sequence"), "log sequence")
    entry = raw.get("entry")
    if not isinstance(entry, dict):
        raise EventError("log entry must be an object")
    _reject_unknown_fields(
        entry,
        {"timestamp", "level", "component", "message", "iteration"},
        "log entry",
    )
    level = _text(entry.get("level"), "log entry level", maximum=16)
    if level not in LEVELS:
        raise EventError("log entry level is not supported")
    normalized = {
        "timestamp": _timestamp(entry.get("timestamp")),
        "level": level,
        "component": _identifier(entry.get("component"), "log entry component"),
        "message": _text(
            entry.get("message"),
            "log entry message",
            maximum=MAX_LOG_MESSAGE_LENGTH,
        ),
    }
    if "iteration" in entry:
        normalized["iteration"] = _integer(
            entry["iteration"],
            "log entry iteration",
            maximum=MAX_ITERATION,
        )
    return {"type": "log", "sequence": sequence, "entry": normalized}


def validate_artifact_descriptor(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise EventError("artifact descriptor must be an object")
    _reject_unknown_fields(
        raw,
        {
            "artifact_id",
            "kind",
            "label",
            "iteration",
            "checkpoint_id",
            "size_bytes",
            "content_type",
            "encoding",
            "temporary",
            "expires_at",
            "shape",
            "dtype",
        },
        "artifact descriptor",
    )
    artifact_id = _identifier(raw.get("artifact_id"), "artifact_id")
    kind = _text(raw.get("kind"), "artifact kind", maximum=48)
    if kind not in ARTIFACT_KINDS:
        raise EventError("artifact kind is not supported")
    temporary = raw.get("temporary", False)
    if not isinstance(temporary, bool):
        raise EventError("artifact temporary must be a boolean")
    descriptor: dict[str, Any] = {
        "artifact_id": artifact_id,
        "kind": kind,
        "label": _text(raw.get("label"), "artifact label", maximum=240),
        "size_bytes": _integer(
            raw.get("size_bytes"),
            "artifact size_bytes",
            maximum=2**63 - 1,
        ),
        "content_type": _text(
            raw.get("content_type"),
            "artifact content_type",
            maximum=128,
        ),
        "encoding": _identifier(raw.get("encoding"), "artifact encoding"),
        "temporary": temporary,
    }
    if "iteration" in raw:
        descriptor["iteration"] = _integer(
            raw["iteration"],
            "artifact iteration",
            maximum=MAX_ITERATION,
        )
    if "checkpoint_id" in raw:
        descriptor["checkpoint_id"] = _identifier(
            raw["checkpoint_id"],
            "artifact checkpoint_id",
        )
    if "expires_at" in raw:
        descriptor["expires_at"] = _timestamp(raw["expires_at"])
    if "shape" in raw:
        shape = raw["shape"]
        if not isinstance(shape, list) or not 1 <= len(shape) <= 8:
            raise EventError("artifact shape must be a bounded array")
        descriptor["shape"] = [
            _integer(
                dimension,
                "artifact shape dimension",
                minimum=1,
                maximum=MAX_ARRAY_DIMENSION,
            )
            for dimension in shape
        ]
    if "dtype" in raw:
        descriptor["dtype"] = _identifier(raw["dtype"], "artifact dtype")
    if kind == "samples":
        if descriptor.get("dtype") != "u8" or descriptor["encoding"] != "raw":
            raise EventError("sample artifacts require raw u8 data")
        shape = descriptor.get("shape")
        if shape is None or math.prod(shape) != descriptor["size_bytes"]:
            raise EventError("sample shape does not match size_bytes")
        if "iteration" not in descriptor:
            raise EventError("sample artifacts require an iteration")
    return descriptor


def validate_catalog_message(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise EventError("catalog frame must be an object")
    _reject_unknown_fields(raw, {"type", "revision", "artifacts"}, "catalog frame")
    if raw.get("type") != "catalog":
        raise EventError("catalog frame type is invalid")
    revision = _integer(raw.get("revision"), "catalog revision")
    artifacts = raw.get("artifacts")
    if not isinstance(artifacts, list) or len(artifacts) > MAX_CATALOG_ITEMS:
        raise EventError("catalog artifacts must be a bounded array")
    normalized = [validate_artifact_descriptor(item) for item in artifacts]
    identifiers = [item["artifact_id"] for item in normalized]
    if len(identifiers) != len(set(identifiers)):
        raise EventError("catalog artifact identifiers must be unique")
    return {"type": "catalog", "revision": revision, "artifacts": normalized}


def encode_binary_frame(header: Any, payload: bytes) -> bytes:
    normalized = validate_binary_header(header, payload_size=len(payload))
    encoded_header = json.dumps(
        normalized,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    if len(encoded_header) > MAX_BINARY_HEADER_BYTES:
        raise EventError("binary frame header is too large")
    return struct.pack(">I", len(encoded_header)) + encoded_header + payload


def decode_binary_frame(frame: bytes, *, max_payload_bytes: int) -> tuple[dict[str, Any], bytes]:
    if len(frame) < 4:
        raise EventError("binary frame is truncated")
    header_size = struct.unpack(">I", frame[:4])[0]
    if not 1 <= header_size <= MAX_BINARY_HEADER_BYTES:
        raise EventError("binary frame header size is invalid")
    if len(frame) < 4 + header_size:
        raise EventError("binary frame header is truncated")
    try:
        raw_header = json.loads(
            frame[4 : 4 + header_size].decode("utf-8"),
            parse_constant=_reject_json_constant,
        )
    except (UnicodeDecodeError, ValueError) as error:
        raise EventError("binary frame header is invalid JSON") from error
    payload = frame[4 + header_size :]
    if len(payload) > max_payload_bytes:
        raise EventError("binary frame payload exceeds the configured limit")
    return validate_binary_header(raw_header, payload_size=len(payload)), payload


def validate_binary_header(raw: Any, *, payload_size: int) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise EventError("binary frame header must be an object")
    _reject_unknown_fields(
        raw,
        {
            "type",
            "request_id",
            "artifact_id",
            "kind",
            "encoding",
            "content_type",
            "size_bytes",
            "iteration",
            "shape",
            "dtype",
            "label",
            "temporary",
        },
        "binary frame header",
    )
    if raw.get("type") != "artifact.data":
        raise EventError("binary frame type is invalid")
    descriptor = validate_artifact_descriptor(
        {
            "artifact_id": raw.get("artifact_id"),
            "kind": raw.get("kind"),
            "label": raw.get("label", raw.get("artifact_id")),
            "size_bytes": raw.get("size_bytes"),
            "content_type": raw.get("content_type"),
            "encoding": raw.get("encoding"),
            "temporary": raw.get("temporary", False),
            **({"iteration": raw["iteration"]} if "iteration" in raw else {}),
            **({"shape": raw["shape"]} if "shape" in raw else {}),
            **({"dtype": raw["dtype"]} if "dtype" in raw else {}),
        }
    )
    if descriptor["size_bytes"] != payload_size:
        raise EventError("binary payload size does not match size_bytes")
    request_id = raw.get("request_id")
    return {
        "type": "artifact.data",
        "request_id": (
            _uuid_text(request_id, "request_id") if request_id is not None else None
        ),
        **descriptor,
    }


def validate_request_record(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise EventError("artifact request must be an object")
    _reject_unknown_fields(
        raw,
        {
            "request_id",
            "artifact_id",
            "status",
            "created_at",
            "updated_at",
            "error",
            "cache_id",
        },
        "artifact request",
    )
    status = _text(raw.get("status"), "artifact request status", maximum=32)
    if status not in REQUEST_STATUSES:
        raise EventError("artifact request status is not supported")
    error = raw.get("error")
    cache_id = raw.get("cache_id")
    return {
        "request_id": _uuid_text(raw.get("request_id"), "request_id"),
        "artifact_id": _identifier(raw.get("artifact_id"), "artifact_id"),
        "status": status,
        "created_at": _timestamp(raw.get("created_at")),
        "updated_at": _timestamp(raw.get("updated_at")),
        "error": (
            _text(
                error,
                "artifact request error",
                maximum=1_024,
                allow_empty=True,
            )
            if error is not None
            else None
        ),
        "cache_id": (
            _identifier(cache_id, "cache_id") if cache_id is not None else None
        ),
    }


def validate_cached_artifact_item(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise EventError("cached artifact must be an object")
    _reject_unknown_fields(
        raw,
        {
            "cache_id",
            "request_id",
            "artifact_id",
            "kind",
            "label",
            "iteration",
            "size_bytes",
            "content_type",
            "encoding",
            "temporary",
            "shape",
            "dtype",
            "relative_path",
            "sha256",
            "received_at",
        },
        "cached artifact",
    )
    descriptor = validate_artifact_descriptor(
        {
            name: raw[name]
            for name in (
                "artifact_id",
                "kind",
                "label",
                "iteration",
                "size_bytes",
                "content_type",
                "encoding",
                "temporary",
                "shape",
                "dtype",
            )
            if name in raw
        }
    )
    request_id = raw.get("request_id")
    relative_path = _text(
        raw.get("relative_path"),
        "cached artifact relative_path",
        maximum=512,
    )
    path = Path(relative_path)
    if (
        path.is_absolute()
        or ".." in path.parts
        or "." in path.parts
        or len(path.parts) != 2
    ):
        raise EventError("cached artifact relative_path is unsafe")
    checksum = _text(raw.get("sha256"), "cached artifact sha256", maximum=64)
    if not SHA256_PATTERN.fullmatch(checksum):
        raise EventError("cached artifact sha256 is invalid")
    return {
        "cache_id": _identifier(raw.get("cache_id"), "cache_id"),
        "request_id": (
            _uuid_text(request_id, "request_id") if request_id is not None else None
        ),
        **descriptor,
        "relative_path": relative_path,
        "sha256": checksum,
        "received_at": _timestamp(raw.get("received_at")),
    }


def _bounded_append(items: list[Any], value: Any, maximum: int) -> int:
    items.append(value)
    removed = max(0, len(items) - maximum)
    if removed:
        del items[:removed]
    return removed


@dataclass
class RunState:
    run_uuid: str
    run_id: str
    display_order: int
    max_points: int
    max_activity: int
    max_allocations: int
    max_logs: int
    title: str = ""
    status: str = "unknown"
    started_at: str | None = None
    finished_at: str | None = None
    last_update_at: str | None = None
    last_sequence: int | None = None
    last_fingerprint: str | None = None
    revision: int = 0
    expected_iterations: int | None = None
    current_iteration: int | None = None
    core_hour_budget: float | None = None
    core_hours_spent: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)
    tags: dict[str, str] = field(default_factory=dict)
    allocations: list[dict[str, Any]] = field(default_factory=list)
    checkpoints: list[dict[str, Any]] = field(default_factory=list)
    checkpoint_count: int = 0
    energy_points: list[dict[str, Any]] = field(default_factory=list)
    energy_points_dropped: int = 0
    ess_points: list[dict[str, Any]] = field(default_factory=list)
    ess_points_dropped: int = 0
    ess_lowest: dict[str, Any] | None = None
    ess_highest: dict[str, Any] | None = None
    iteration_shortest: dict[str, Any] | None = None
    iteration_longest: dict[str, Any] | None = None
    current_iteration_seconds: float | None = None
    metrics: dict[str, Any] = field(default_factory=dict)
    incidents: dict[str, float | int] = field(
        default_factory=lambda: {
            "numerical_error": 0,
            "crash": 0,
            "reset": 0,
            "stall": 0,
            "wasted_node_seconds": 0.0,
        }
    )
    activity: list[dict[str, Any]] = field(default_factory=list)
    registration: dict[str, Any] = field(default_factory=dict)
    registered_at: str | None = None
    connected: bool = False
    connection_id: str | None = None
    connected_at: str | None = None
    disconnected_at: str | None = None
    disconnect_reason: str | None = None
    last_log_sequence: int | None = None
    last_log_fingerprint: str | None = None
    logs: list[dict[str, Any]] = field(default_factory=list)
    logs_dropped: int = 0
    catalog_revision: int | None = None
    catalog_fingerprint: str | None = None
    catalog: OrderedDict[str, dict[str, Any]] = field(default_factory=OrderedDict)
    requests: OrderedDict[str, dict[str, Any]] = field(default_factory=OrderedDict)
    cached_artifacts: OrderedDict[str, dict[str, Any]] = field(
        default_factory=OrderedDict
    )
    sample_subscription: bool = False
    sample_subscription_retention: int = 3
    started_event_seen: bool = False
    finished_event_seen: bool = False

    def __post_init__(self) -> None:
        if not self.title:
            self.title = self.run_id

    def apply_registration(
        self,
        message: dict[str, Any],
        *,
        registered_at: str,
        revision: int,
    ) -> None:
        if message["run_id"] != self.run_id:
            raise EventConflict("run UUID is already bound to a different run_id")
        self.registration = deepcopy(message["registration"])
        self.title = self.registration["title"]
        if self.registered_at is None:
            self.registered_at = registered_at
        self.sample_subscription_retention = self.registration[
            "sample_retention_iterations"
        ]
        self.revision = revision

    def set_connection(
        self,
        *,
        connected: bool,
        revision: int,
        connection_id: str | None = None,
        timestamp: str | None = None,
        reason: str | None = None,
    ) -> None:
        self.connected = connected
        self.connection_id = connection_id if connected else None
        if connected:
            self.connected_at = timestamp
            self.disconnected_at = None
            self.disconnect_reason = None
        else:
            self.disconnected_at = timestamp
            self.disconnect_reason = reason
            self.sample_subscription = False
        self.revision = revision

    def validate_log_transition(self, message: dict[str, Any]) -> bool:
        fingerprint = event_fingerprint(message)
        if self.last_log_sequence is None:
            return False
        if (
            message["sequence"] == self.last_log_sequence
            and fingerprint == self.last_log_fingerprint
        ):
            return True
        if message["sequence"] <= self.last_log_sequence:
            raise EventConflict("log sequence is stale or conflicting")
        return False

    def apply_log(self, message: dict[str, Any], revision: int) -> None:
        entry = deepcopy(message["entry"])
        entry["sequence"] = message["sequence"]
        self.logs_dropped += _bounded_append(self.logs, entry, self.max_logs)
        self.last_log_sequence = message["sequence"]
        self.last_log_fingerprint = event_fingerprint(message)
        self.last_update_at = entry["timestamp"]
        self.revision = revision

    def validate_catalog_transition(self, message: dict[str, Any]) -> bool:
        fingerprint = event_fingerprint(message)
        if self.catalog_revision is None:
            return False
        if (
            message["revision"] == self.catalog_revision
            and fingerprint == self.catalog_fingerprint
        ):
            return True
        if message["revision"] <= self.catalog_revision:
            raise EventConflict("catalog revision is stale or conflicting")
        return False

    def apply_catalog(self, message: dict[str, Any], revision: int) -> None:
        self.catalog = OrderedDict(
            (item["artifact_id"], deepcopy(item)) for item in message["artifacts"]
        )
        self.catalog_revision = message["revision"]
        self.catalog_fingerprint = event_fingerprint(message)
        self.revision = revision

    def validate_transition(self, event: dict[str, Any]) -> None:
        sequence = event["sequence"]
        fingerprint = event_fingerprint(event)
        if self.last_sequence is not None:
            if sequence == self.last_sequence and fingerprint == self.last_fingerprint:
                return
            if sequence <= self.last_sequence:
                raise EventConflict("sequence is stale or conflicts with the latest event")

        event_type = event["type"]
        if self.finished_event_seen:
            raise EventConflict("run already has a terminal event")
        if event_type == "run.started" and self.started_event_seen:
            raise EventConflict("run.started was already recorded")
        if event_type == "progress.sample":
            iteration = event["iteration"]
            if self.current_iteration is not None and iteration < self.current_iteration:
                raise EventConflict("progress iteration moved backwards")
        if event_type == "allocation.started":
            allocation_id = event["allocation_id"]
            if any(item["allocation_id"] == allocation_id for item in self.allocations):
                raise EventConflict("allocation_id was already recorded")
            if len(self.allocations) >= self.max_allocations:
                raise StoreCapacityError("allocation history reached its configured bound")
        if event_type == "allocation.finished":
            allocation = self._allocation(event["allocation_id"])
            if allocation is None:
                raise EventConflict("allocation.finished has no matching start")
            if allocation["finished_at"] is not None:
                raise EventConflict("allocation was already finished")

    def is_latest_duplicate(self, event: dict[str, Any]) -> bool:
        return (
            self.last_sequence == event["sequence"]
            and self.last_fingerprint == event_fingerprint(event)
        )

    def _allocation(self, allocation_id: str) -> dict[str, Any] | None:
        return next(
            (
                allocation
                for allocation in self.allocations
                if allocation["allocation_id"] == allocation_id
            ),
            None,
        )

    def _record_activity(self, event: dict[str, Any]) -> None:
        data = event["data"]
        detail = (
            data.get("note")
            or data.get("phase")
            or data.get("outcome")
            or data.get("category")
            or ""
        )
        _bounded_append(
            self.activity,
            {
                "timestamp": event["timestamp"],
                "type": event["type"],
                "component": event["component"],
                "level": event["level"],
                "iteration": event.get("iteration"),
                "allocation_id": event.get("allocation_id"),
                "detail": detail,
            },
            self.max_activity,
        )

    def apply(self, event: dict[str, Any], revision: int) -> None:
        event_type = event["type"]
        data = event["data"]

        if event_type == "run.started":
            self.started_event_seen = True
            self.title = self.registration.get("title") or data["title"]
            self.status = "running"
            self.started_at = event["timestamp"]
            self.expected_iterations = data["expected_iterations"]
            self.core_hour_budget = float(data["core_hour_budget"])
            self.metadata = deepcopy(data.get("metadata", {}))

        elif event_type == "allocation.started":
            self.allocations.append(
                {
                    "allocation_id": event["allocation_id"],
                    "started_at": event["timestamp"],
                    "finished_at": None,
                    "outcome": "running",
                    "note": data.get("note", ""),
                    "nodes": data.get("nodes"),
                    "gpus_per_node": data.get("gpus_per_node"),
                    "accelerator": data.get("accelerator"),
                    "peak_fp32_tflops": data.get("peak_fp32_tflops"),
                    "core_hours": None,
                }
            )

        elif event_type == "allocation.finished":
            allocation = self._allocation(event["allocation_id"])
            assert allocation is not None
            allocation["finished_at"] = event["timestamp"]
            allocation["outcome"] = data["outcome"]
            allocation["note"] = data.get("note") or allocation["note"]
            allocation["core_hours"] = float(data["core_hours"])
            self.core_hours_spent += float(data["core_hours"])

        elif event_type == "progress.sample":
            iteration = event["iteration"]
            self.current_iteration = iteration
            self.status = "running"
            if "iteration_seconds" in data:
                seconds = float(data["iteration_seconds"])
                timing = {"iteration": iteration, "seconds": seconds}
                self.current_iteration_seconds = seconds
                if (
                    self.iteration_shortest is None
                    or seconds < self.iteration_shortest["seconds"]
                ):
                    self.iteration_shortest = timing
                if (
                    self.iteration_longest is None
                    or seconds > self.iteration_longest["seconds"]
                ):
                    self.iteration_longest = timing
            if "energy" in data:
                self.energy_points_dropped += _bounded_append(
                    self.energy_points,
                    {
                        "iteration": iteration,
                        "timestamp": event["timestamp"],
                        "value": float(data["energy"]),
                        "moving_average": (
                            float(data["energy_moving_average"])
                            if "energy_moving_average" in data
                            else None
                        ),
                    },
                    self.max_points,
                )
            if "ess_percent" in data:
                ess_point = {
                    "iteration": iteration,
                    "timestamp": event["timestamp"],
                    "value": float(data["ess_percent"]),
                }
                self.ess_points_dropped += _bounded_append(
                    self.ess_points,
                    ess_point,
                    self.max_points,
                )
                if self.ess_lowest is None or ess_point["value"] < self.ess_lowest["value"]:
                    self.ess_lowest = deepcopy(ess_point)
                if self.ess_highest is None or ess_point["value"] > self.ess_highest["value"]:
                    self.ess_highest = deepcopy(ess_point)
            for name in (
                "gpu_tflops",
                "gpu_tpp_percent",
                "gpu_memory_used_gib",
                "gpu_memory_total_gib",
                "throughput",
                "throughput_unit",
                "eta_seconds",
                "phase",
            ):
                if name in data:
                    self.metrics[name] = data[name]

        elif event_type == "checkpoint.saved":
            self.checkpoint_count += 1
            _bounded_append(
                self.checkpoints,
                {
                    "iteration": event["iteration"],
                    "timestamp": event["timestamp"],
                    "note": data.get("note", ""),
                },
                128,
            )

        elif event_type == "incident.recorded":
            category = data["category"]
            count = data["count"]
            self.incidents[category] = self.incidents.get(category, 0) + count
            if category in {"crash", "reset", "stall"}:
                self.incidents["wasted_node_seconds"] += float(
                    data.get("duration_seconds", 0)
                )
            if category == "stall":
                self.status = "stalled"

        elif event_type == "heartbeat":
            if "phase" in data:
                self.metrics["phase"] = data["phase"]
            if "status" in data:
                self.status = data["status"]

        elif event_type == "run.finished":
            self.finished_event_seen = True
            self.finished_at = event["timestamp"]
            self.status = data["outcome"]

        self.tags.update(event.get("tags", {}))
        self.last_update_at = event["timestamp"]
        self.last_sequence = event["sequence"]
        self.last_fingerprint = event_fingerprint(event)
        self.revision = revision
        self._record_activity(event)

    def summary(self) -> dict[str, Any]:
        progress_percent = None
        if self.expected_iterations and self.current_iteration is not None:
            progress_percent = min(
                100.0,
                100.0 * self.current_iteration / self.expected_iterations,
            )
        return {
            "run_uuid": self.run_uuid,
            "run_id": self.run_id,
            "display_order": self.display_order,
            "title": self.title,
            "status": self.status,
            "connected": self.connected,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "last_update_at": self.last_update_at,
            "current_iteration": self.current_iteration,
            "expected_iterations": self.expected_iterations,
            "progress_percent": progress_percent,
            "phase": self.metrics.get("phase"),
            "revision": self.revision,
        }

    def public_state(self) -> dict[str, Any]:
        latest_checkpoint = self.checkpoints[-1] if self.checkpoints else None
        checkpoint_interval = None
        if len(self.checkpoints) >= 2:
            checkpoint_interval = (
                self.checkpoints[-1]["iteration"]
                - self.checkpoints[-2]["iteration"]
            )
        telemetry_hardware = next(
            (
                {
                    "nodes": allocation["nodes"],
                    "gpus_per_node": allocation["gpus_per_node"],
                    "accelerator": allocation["accelerator"],
                    "peak_fp32_tflops": allocation["peak_fp32_tflops"],
                }
                for allocation in reversed(self.allocations)
                if allocation["nodes"] is not None
                or allocation["gpus_per_node"] is not None
                or allocation["accelerator"] is not None
                or allocation["peak_fp32_tflops"] is not None
            ),
            {},
        )
        registered_hardware = self.registration.get("hardware", {})
        hardware = deepcopy(registered_hardware or telemetry_hardware)
        if registered_hardware and telemetry_hardware:
            hardware.setdefault("nodes", telemetry_hardware.get("nodes"))
            hardware.setdefault(
                "gpus_per_node",
                telemetry_hardware.get("gpus_per_node"),
            )
            hardware.setdefault("gpu_model", telemetry_hardware.get("accelerator"))
            hardware.setdefault(
                "peak_fp32_tflops",
                telemetry_hardware.get("peak_fp32_tflops"),
            )
        result = self.summary()
        result.update(
            {
                "sequence": self.last_sequence,
                "core_hour_budget": self.core_hour_budget,
                "core_hours_spent": self.core_hours_spent,
                "metadata": deepcopy(self.metadata),
                "tags": deepcopy(self.tags),
                "hardware": hardware,
                "allocations": deepcopy(self.allocations),
                "checkpoints": {
                    "count": self.checkpoint_count,
                    "latest": deepcopy(latest_checkpoint),
                    "recent_interval": checkpoint_interval,
                },
                "iteration_timing": {
                    "current_seconds": self.current_iteration_seconds,
                    "shortest": deepcopy(self.iteration_shortest),
                    "longest": deepcopy(self.iteration_longest),
                },
                "energy": {
                    "points": deepcopy(self.energy_points),
                    "dropped_points": self.energy_points_dropped,
                },
                "ess": {
                    "points": deepcopy(self.ess_points),
                    "dropped_points": self.ess_points_dropped,
                    "lowest": deepcopy(self.ess_lowest),
                    "highest": deepcopy(self.ess_highest),
                },
                "metrics": deepcopy(self.metrics),
                "incidents": deepcopy(self.incidents),
                "activity": deepcopy(self.activity),
                "registration": deepcopy(self.registration),
                "registered_at": self.registered_at,
                "connection": {
                    "connected": self.connected,
                    "connection_id": self.connection_id,
                    "connected_at": self.connected_at,
                    "disconnected_at": self.disconnected_at,
                    "disconnect_reason": self.disconnect_reason,
                },
                "logs": {
                    "entries": deepcopy(self.logs),
                    "dropped_entries": self.logs_dropped,
                    "last_sequence": self.last_log_sequence,
                },
                "catalog": {
                    "revision": self.catalog_revision,
                    "artifacts": deepcopy(list(self.catalog.values())),
                },
                "requests": deepcopy(list(self.requests.values())),
                "cached_artifacts": deepcopy(list(self.cached_artifacts.values())),
                "sample_subscription": {
                    "enabled": self.sample_subscription,
                    "retention_iterations": self.sample_subscription_retention,
                },
            }
        )
        return result


class DashboardStore:
    def __init__(
        self,
        *,
        state_file: Path | None = None,
        journal: Any | None = None,
        max_runs: int = 32,
        max_points: int = 4_000,
        max_activity: int = 48,
        max_allocations: int = 128,
        max_logs: int = 2_000,
        max_requests: int = 256,
    ) -> None:
        if (
            max_runs < 1
            or max_points < 2
            or max_activity < 1
            or max_allocations < 1
            or max_logs < 1
            or max_requests < 1
        ):
            raise ValueError("store bounds must be positive")
        if state_file is not None and journal is not None:
            raise ValueError("state_file and journal are mutually exclusive")
        if journal is not None and not all(
            hasattr(journal, method)
            for method in ("append", "records", "upsert_snapshot")
        ):
            raise ValueError("journal does not implement the persistence interface")
        self.state_file = state_file
        self.journal = journal
        self.max_runs = max_runs
        self.max_points = max_points
        self.max_activity = max_activity
        self.max_allocations = max_allocations
        self.max_logs = max_logs
        self.max_requests = max_requests
        self.runs: OrderedDict[str, RunState] = OrderedDict()
        self.uuid_by_run_id: dict[str, str] = {}
        self.next_display_order = 0
        self.revision = 0
        self.lock = RLock()
        if (
            self.state_file is not None
            and self.state_file.exists()
        ) or self.journal is not None:
            self._replay()
            self._finalize_replay()
            for run in self.runs.values():
                self._sync_snapshot(run)

    def _make_run(
        self,
        *,
        run_uuid: str,
        run_id: str,
        display_order: int | None = None,
    ) -> RunState:
        if display_order is None:
            display_order = self.next_display_order
        self.next_display_order = max(self.next_display_order, display_order + 1)
        return RunState(
            run_uuid=run_uuid,
            run_id=run_id,
            display_order=display_order,
            max_points=self.max_points,
            max_activity=self.max_activity,
            max_allocations=self.max_allocations,
            max_logs=self.max_logs,
        )

    def _append_record(self, record: dict[str, Any]) -> None:
        try:
            if self.journal is not None:
                self.journal.append(record)
            elif self.state_file is not None:
                self.state_file.parent.mkdir(parents=True, exist_ok=True)
                with self.state_file.open("a", encoding="utf-8") as stream:
                    stream.write(
                        json.dumps(
                            record,
                            ensure_ascii=False,
                            separators=(",", ":"),
                            sort_keys=True,
                        )
                    )
                    stream.write("\n")
                    stream.flush()
            else:
                raise AssertionError("persistence is not configured")
        except Exception as error:
            raise PersistenceError("display cache append failed") from error

    def _has_persistence(self) -> bool:
        return self.state_file is not None or self.journal is not None

    def _sync_snapshot(self, run: RunState) -> None:
        if self.journal is None:
            return
        try:
            self.journal.upsert_snapshot(run.public_state())
        except Exception as error:
            raise PersistenceError("current run snapshot update failed") from error

    def _next_revision(self) -> int:
        self.revision += 1
        return self.revision

    def _register_validated(
        self,
        message: dict[str, Any],
        *,
        persist: bool,
        registered_at: str,
        display_order: int | None = None,
    ) -> tuple[RunState, bool]:
        run_uuid = message["run_uuid"]
        run_id = message["run_id"]
        run = self.runs.get(run_uuid)
        reconnect = run is not None
        existing_uuid = self.uuid_by_run_id.get(run_id)
        if existing_uuid is not None and existing_uuid != run_uuid:
            raise EventConflict("run_id is already bound to a different UUID")
        if run is not None and run.run_id != run_id:
            raise EventConflict("run UUID is already bound to a different run_id")
        if (
            run is not None
            and display_order is not None
            and run.display_order != display_order
        ):
            raise EventConflict("run display order changed during replay")
        if run is None and len(self.runs) >= self.max_runs:
            raise StoreCapacityError("run count reached its configured bound")
        if (
            run is None
            and display_order is not None
            and any(item.display_order == display_order for item in self.runs.values())
        ):
            raise EventConflict("run display order is duplicated")
        if persist and self._has_persistence():
            self._append_record(
                {
                    "record_type": "registration",
                    "registered_at": registered_at,
                    "display_order": (
                        self.next_display_order
                        if display_order is None
                        else display_order
                    ),
                    "message": message,
                }
            )
        if run is None:
            run = self._make_run(
                run_uuid=run_uuid,
                run_id=run_id,
                display_order=display_order,
            )
            self.runs[run_uuid] = run
            self.uuid_by_run_id[run_id] = run_uuid
        run.apply_registration(
            message,
            registered_at=registered_at,
            revision=self._next_revision(),
        )
        if persist:
            self._sync_snapshot(run)
        return run, reconnect

    def register(self, raw: Any) -> tuple[RunState, bool]:
        message = validate_registration_message(raw)
        with self.lock:
            return self._register_validated(
                message,
                persist=True,
                registered_at=utc_timestamp(),
            )

    @staticmethod
    def legacy_uuid(run_id: str) -> str:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"observability-legacy:{run_id}"))

    def _ensure_legacy_run(
        self,
        run_id: str,
        *,
        persist: bool,
        title: str | None = None,
    ) -> RunState:
        existing_uuid = self.uuid_by_run_id.get(run_id)
        if existing_uuid is not None:
            return self.runs[existing_uuid]
        message = validate_registration_message(
            {
                "type": "register",
                "protocol_version": PROVIDER_PROTOCOL_VERSION,
                "run_uuid": self.legacy_uuid(run_id),
                "run_id": run_id,
                "registration": {
                    "title": title or run_id,
                    "description": "",
                    "parameters": {},
                    "hardware": {},
                    "software": {},
                    "sample_retention_iterations": 3,
                },
            }
        )
        run, _ = self._register_validated(
            message,
            persist=persist,
            registered_at=utc_timestamp(),
        )
        return run

    def _legacy_candidate(self, run_id: str) -> RunState:
        return RunState(
            run_uuid=self.legacy_uuid(run_id),
            run_id=run_id,
            display_order=self.next_display_order,
            max_points=self.max_points,
            max_activity=self.max_activity,
            max_allocations=self.max_allocations,
            max_logs=self.max_logs,
        )

    def _apply_validated_event(
        self,
        event: dict[str, Any],
        *,
        persist: bool,
        bound_uuid: str | None,
    ) -> tuple[RunState, bool]:
        if bound_uuid is None:
            existing_uuid = self.uuid_by_run_id.get(event["run_id"])
            if existing_uuid is None:
                candidate = self._legacy_candidate(event["run_id"])
                candidate.validate_transition(event)
                run = self._ensure_legacy_run(
                    event["run_id"],
                    persist=persist,
                    title=(
                        event["data"]["title"]
                        if event["type"] == "run.started"
                        else None
                    ),
                )
            else:
                run = self.runs[existing_uuid]
        else:
            run = self.runs.get(bound_uuid)
            if run is None:
                raise EventConflict("provider must register before sending events")
            if event["run_id"] != run.run_id:
                raise EventConflict("event run_id does not match the provider registration")
        if run.is_latest_duplicate(event):
            return run, True
        run.validate_transition(event)
        if persist and self._has_persistence():
            self._append_record(
                {
                    "record_type": "event",
                    "run_uuid": run.run_uuid,
                    "event": event,
                }
            )
        run.apply(event, self._next_revision())
        if persist:
            self._sync_snapshot(run)
        return run, False

    def ingest(
        self,
        raw: Any,
        *,
        bound_uuid: str | None = None,
    ) -> tuple[RunState, bool]:
        event = validate_event(raw)
        with self.lock:
            return self._apply_validated_event(
                event,
                persist=True,
                bound_uuid=bound_uuid,
            )

    def _apply_validated_log(
        self,
        run_uuid: str,
        message: dict[str, Any],
        *,
        persist: bool,
    ) -> tuple[RunState, bool]:
        run = self.runs.get(run_uuid)
        if run is None:
            raise EventConflict("provider must register before sending logs")
        if run.validate_log_transition(message):
            return run, True
        if persist and self._has_persistence():
            self._append_record(
                {
                    "record_type": "log",
                    "run_uuid": run_uuid,
                    "message": message,
                }
            )
        run.apply_log(message, self._next_revision())
        if persist:
            self._sync_snapshot(run)
        return run, False

    def ingest_log(self, run_uuid: str, raw: Any) -> tuple[RunState, bool]:
        message = validate_log_entry(raw)
        with self.lock:
            return self._apply_validated_log(
                run_uuid,
                message,
                persist=True,
            )

    def _apply_validated_catalog(
        self,
        run_uuid: str,
        message: dict[str, Any],
        *,
        persist: bool,
    ) -> tuple[RunState, bool]:
        run = self.runs.get(run_uuid)
        if run is None:
            raise EventConflict("provider must register before sending a catalog")
        if run.validate_catalog_transition(message):
            return run, True
        if persist and self._has_persistence():
            self._append_record(
                {
                    "record_type": "catalog",
                    "run_uuid": run_uuid,
                    "message": message,
                }
            )
        run.apply_catalog(message, self._next_revision())
        if persist:
            self._sync_snapshot(run)
        return run, False

    def ingest_catalog(self, run_uuid: str, raw: Any) -> tuple[RunState, bool]:
        message = validate_catalog_message(raw)
        with self.lock:
            return self._apply_validated_catalog(
                run_uuid,
                message,
                persist=True,
            )

    def set_connected(
        self,
        run_uuid: str,
        *,
        connection_id: str,
        connected_at: str,
    ) -> RunState:
        with self.lock:
            run = self.runs.get(run_uuid)
            if run is None:
                raise EventConflict("provider must register before connecting")
            run.set_connection(
                connected=True,
                connection_id=connection_id,
                timestamp=connected_at,
                revision=self._next_revision(),
            )
            self._sync_snapshot(run)
            return run

    def set_disconnected(
        self,
        run_uuid: str,
        *,
        connection_id: str,
        reason: str,
        disconnected_at: str | None = None,
    ) -> RunState | None:
        with self.lock:
            run = self.runs.get(run_uuid)
            if run is None or run.connection_id != connection_id:
                return run
            run.set_connection(
                connected=False,
                timestamp=disconnected_at or utc_timestamp(),
                reason=reason,
                revision=self._next_revision(),
            )
            for request in run.requests.values():
                if request["status"] in {"queued", "sent"}:
                    request["status"] = "disconnected"
                    request["updated_at"] = utc_timestamp()
            self._sync_snapshot(run)
            return run

    def _persist_request(self, run_uuid: str, request: dict[str, Any]) -> None:
        if self._has_persistence():
            self._append_record(
                {
                    "record_type": "request",
                    "run_uuid": run_uuid,
                    "request": request,
                }
            )

    def create_artifact_request(
        self,
        run_uuid: str,
        artifact_id: str,
    ) -> dict[str, Any]:
        with self.lock:
            run = self.runs.get(run_uuid)
            if run is None:
                raise EventConflict("run was not found")
            if artifact_id not in run.catalog:
                raise EventConflict("artifact is not present in the current catalog")
            if not run.connected:
                raise EventConflict("experiment provider is disconnected")
            request = {
                "request_id": str(uuid.uuid4()),
                "artifact_id": artifact_id,
                "status": "queued",
                "created_at": utc_timestamp(),
                "updated_at": utc_timestamp(),
                "error": None,
                "cache_id": None,
            }
            if len(run.requests) >= self.max_requests:
                run.requests.popitem(last=False)
            if self._has_persistence():
                self._persist_request(run_uuid, request)
            run.requests[request["request_id"]] = request
            run.revision = self._next_revision()
            self._sync_snapshot(run)
            return deepcopy(request)

    def update_request(
        self,
        run_uuid: str,
        request_id: str,
        *,
        status: str,
        error: str | None = None,
        cache_id: str | None = None,
        persist: bool = True,
    ) -> dict[str, Any]:
        if status not in REQUEST_STATUSES:
            raise EventError("artifact request status is not supported")
        if error is not None:
            error = _text(
                error,
                "artifact request error",
                maximum=1_024,
                allow_empty=True,
            )
        if cache_id is not None:
            cache_id = _identifier(cache_id, "cache_id")
        with self.lock:
            run = self.runs.get(run_uuid)
            if run is None or request_id not in run.requests:
                raise EventConflict("artifact request was not found")
            request = run.requests[request_id]
            request["status"] = status
            request["error"] = error
            request["cache_id"] = cache_id
            request["updated_at"] = utc_timestamp()
            if persist and self._has_persistence():
                self._persist_request(run_uuid, request)
            run.revision = self._next_revision()
            if persist:
                self._sync_snapshot(run)
            return deepcopy(request)

    def record_cached_artifact(
        self,
        run_uuid: str,
        item: dict[str, Any],
        *,
        persist: bool = True,
    ) -> None:
        normalized_item = validate_cached_artifact_item(item)
        with self.lock:
            run = self.runs.get(run_uuid)
            if run is None:
                raise EventConflict("run was not found")
            request_id = normalized_item.get("request_id")
            if request_id is not None:
                request = run.requests.get(request_id)
                if request is None:
                    raise EventConflict("binary response has no matching request")
                if request["status"] not in {"queued", "sent"}:
                    raise EventConflict("artifact request already has a terminal response")
                if request["artifact_id"] != normalized_item["artifact_id"]:
                    raise EventConflict("binary response artifact does not match its request")
            elif (
                normalized_item["kind"] != "samples"
                or not run.sample_subscription
            ):
                raise EventConflict("unsolicited artifact is not an active sample feed")
            if persist and self._has_persistence():
                self._append_record(
                    {
                        "record_type": "cached_artifact",
                        "run_uuid": run_uuid,
                        "item": normalized_item,
                    }
                )
            run.cached_artifacts[normalized_item["cache_id"]] = deepcopy(
                normalized_item
            )
            if request_id is not None:
                self.update_request(
                    run_uuid,
                    request_id,
                    status="cached",
                    cache_id=normalized_item["cache_id"],
                    persist=persist,
                )
            else:
                run.revision = self._next_revision()
            if persist:
                self._sync_snapshot(run)

    def remove_cached_artifact(
        self,
        run_uuid: str,
        cache_id: str,
        *,
        persist: bool = True,
    ) -> None:
        with self.lock:
            run = self.runs.get(run_uuid)
            if run is None or cache_id not in run.cached_artifacts:
                return
            if persist and self._has_persistence():
                self._append_record(
                    {
                        "record_type": "cache_removed",
                        "run_uuid": run_uuid,
                        "cache_id": cache_id,
                    }
                )
            del run.cached_artifacts[cache_id]
            run.revision = self._next_revision()
            if persist:
                self._sync_snapshot(run)

    def set_sample_subscription(
        self,
        run_uuid: str,
        *,
        enabled: bool,
        retention_iterations: int | None = None,
        persist: bool = True,
    ) -> dict[str, Any]:
        if not isinstance(enabled, bool):
            raise EventError("sample subscription enabled must be a boolean")
        with self.lock:
            run = self.runs.get(run_uuid)
            if run is None:
                raise EventConflict("run was not found")
            if enabled and not run.connected:
                raise EventConflict("experiment provider is disconnected")
            if retention_iterations is not None:
                retention = _integer(
                    retention_iterations,
                    "sample retention",
                    minimum=1,
                    maximum=64,
                )
                run.sample_subscription_retention = retention
            run.sample_subscription = enabled
            state = {
                "enabled": run.sample_subscription,
                "retention_iterations": run.sample_subscription_retention,
            }
            if persist and self._has_persistence():
                self._append_record(
                    {
                        "record_type": "sample_subscription",
                        "run_uuid": run_uuid,
                        "state": state,
                    }
                )
            run.revision = self._next_revision()
            if persist:
                self._sync_snapshot(run)
            return deepcopy(state)

    def _replay(self) -> None:
        if self.journal is not None:
            try:
                records = self.journal.records()
                for record_number, raw in enumerate(records, start=1):
                    try:
                        self._replay_record(raw)
                    except (KeyError, TypeError, ValueError, EventError) as error:
                        raise PersistenceError(
                            f"display cache is invalid at record {record_number}"
                        ) from error
            except PersistenceError:
                raise
            except Exception as error:
                raise PersistenceError("display cache replay failed") from error
            return

        assert self.state_file is not None
        try:
            with self.state_file.open("r", encoding="utf-8") as stream:
                for line_number, line in enumerate(stream, start=1):
                    if not line.strip():
                        continue
                    try:
                        raw = json.loads(line, parse_constant=_reject_json_constant)
                        self._replay_record(raw)
                    except (KeyError, TypeError, ValueError, EventError) as error:
                        raise PersistenceError(
                            f"display cache is invalid at line {line_number}"
                        ) from error
        except OSError as error:
            raise PersistenceError("display cache replay failed") from error

    def _replay_record(self, raw: Any) -> None:
        if not isinstance(raw, dict):
            raise EventError("display cache record must be an object")
        record_type = raw.get("record_type")
        if record_type is None:
            event = validate_event(raw)
            self._apply_validated_event(
                event,
                persist=False,
                bound_uuid=None,
            )
            return
        if record_type == "registration":
            message = validate_registration_message(raw.get("message"))
            self._register_validated(
                message,
                persist=False,
                registered_at=_timestamp(raw.get("registered_at")),
                display_order=_integer(
                    raw.get("display_order"),
                    "display_order",
                    maximum=10**9,
                ),
            )
            return
        if record_type == "event":
            event = validate_event(raw.get("event"))
            raw_run_uuid = raw.get("run_uuid")
            if raw_run_uuid is None:
                run_uuid = self.uuid_by_run_id.get(event["run_id"])
                if run_uuid is None:
                    raise EventConflict("event record precedes registration")
            else:
                run_uuid = _uuid_text(raw_run_uuid, "run_uuid")
            self._apply_validated_event(
                event,
                persist=False,
                bound_uuid=run_uuid,
            )
            return
        run_uuid = _uuid_text(raw.get("run_uuid"), "run_uuid")
        if record_type == "log":
            self._apply_validated_log(
                run_uuid,
                validate_log_entry(raw.get("message")),
                persist=False,
            )
        elif record_type == "catalog":
            self._apply_validated_catalog(
                run_uuid,
                validate_catalog_message(raw.get("message")),
                persist=False,
            )
        elif record_type == "request":
            run = self.runs.get(run_uuid)
            if run is None:
                raise EventConflict("request record precedes registration")
            request = validate_request_record(raw.get("request"))
            run.requests[request["request_id"]] = request
            run.revision = self._next_revision()
        elif record_type == "cached_artifact":
            item = validate_cached_artifact_item(raw.get("item"))
            run = self.runs.get(run_uuid)
            if run is None:
                raise EventConflict("cached artifact record precedes registration")
            cache_id = _identifier(item.get("cache_id"), "cache_id")
            run.cached_artifacts[cache_id] = item
            request_id = item.get("request_id")
            if request_id is not None and request_id in run.requests:
                run.requests[request_id]["status"] = "cached"
                run.requests[request_id]["cache_id"] = cache_id
            run.revision = self._next_revision()
        elif record_type == "cache_removed":
            self.remove_cached_artifact(
                run_uuid,
                _identifier(raw.get("cache_id"), "cache_id"),
                persist=False,
            )
        elif record_type == "sample_subscription":
            state = raw.get("state")
            if not isinstance(state, dict):
                raise EventError("sample subscription state must be an object")
            self.set_sample_subscription(
                run_uuid,
                enabled=False,
                retention_iterations=state.get("retention_iterations"),
                persist=False,
            )
        else:
            raise EventError("display cache record type is unsupported")

    def _finalize_replay(self) -> None:
        for run in self.runs.values():
            run.connected = False
            run.connection_id = None
            run.sample_subscription = False
            for request in run.requests.values():
                if request["status"] in {"queued", "sent"}:
                    request["status"] = "disconnected"

    def summaries(self) -> list[dict[str, Any]]:
        with self.lock:
            return [deepcopy(run.summary()) for run in self.runs.values()]

    def get(self, identifier: str) -> RunState | None:
        with self.lock:
            run = self.runs.get(identifier)
            if run is not None:
                return run
            run_uuid = self.uuid_by_run_id.get(identifier)
            return self.runs.get(run_uuid) if run_uuid is not None else None

    def public_state(self, identifier: str) -> dict[str, Any] | None:
        with self.lock:
            run = self.get(identifier)
            return deepcopy(run.public_state()) if run is not None else None

    def forget_runs(self) -> int:
        """Drop every in-memory run record and report how many were dropped.

        The journal is left untouched, because the writer role is append-only by
        design and clearing persisted telemetry is an out-of-band operation for
        the database owner. This releases the bounded in-memory store, which
        otherwise refuses new registrations once max_runs is reached, so a demo
        that restarts runs on a cycle can keep going. The display order counter
        keeps advancing so surviving snapshot rows cannot collide with a reused
        order.
        """
        with self.lock:
            forgotten = len(self.runs)
            self.runs.clear()
            self.uuid_by_run_id.clear()
            self.revision += 1
            return forgotten

    def connection_resume(self, run_uuid: str) -> dict[str, Any]:
        with self.lock:
            run = self.runs.get(run_uuid)
            if run is None:
                raise EventConflict("run was not found")
            return {
                "last_event_sequence": run.last_sequence,
                "last_log_sequence": run.last_log_sequence,
                "catalog_revision": run.catalog_revision,
            }


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"invalid JSON number {value}")
