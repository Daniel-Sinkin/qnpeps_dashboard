#!/usr/bin/env python3
"""HTTP, WebSocket, command, and artifact broker regression tests."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
import uuid

from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from protocol import encode_binary_frame
from server import create_application


RUN_UUID = "b9859aa5-bde2-4e4f-a581-e589851711d8"
TIMESTAMP = "2026-07-24T12:00:00Z"


def registration(
    *,
    run_uuid: str = RUN_UUID,
    run_id: str = "socket-run",
    title: str = "Socket run",
) -> dict:
    return {
        "type": "register",
        "protocol_version": 2,
        "run_uuid": run_uuid,
        "run_id": run_id,
        "registration": {
            "title": title,
            "description": "WebSocket integration test",
            "parameters": {"lattice": [32, 32], "samples": 4096},
            "hardware": {
                "system": "JUPITER Booster",
                "hostname": "test-node",
                "scheduler": "Slurm",
                "nodes": 1,
                "cpu": "Neoverse V2",
                "gpu_model": "GH200",
                "gpus_per_node": 4,
                "gpu_memory_gib": 96,
            },
            "software": {
                "library_name": "cuQuantumNaturalfPEPS",
                "library_version": "0.1.0",
                "library_git_sha": "01234567",
                "cuda": "13.0",
                "julia": "1.11.5",
                "driver": "580.65",
                "dependencies": {"CUDA.jl": "5.8.2"},
            },
            "sample_retention_iterations": 3,
        },
    }


def started(*, run_id: str = "socket-run", sequence: int = 1) -> dict:
    return {
        "schema_version": 1,
        "run_id": run_id,
        "sequence": sequence,
        "timestamp": TIMESTAMP,
        "type": "run.started",
        "component": "test",
        "level": "info",
        "data": {
            "title": "Telemetry title",
            "expected_iterations": 20,
            "core_hour_budget": 1000,
            "metadata": {},
        },
    }


def checkpoint_descriptor(payload: bytes) -> dict:
    return {
        "artifact_id": "peps-7",
        "kind": "peps",
        "label": "PEPS checkpoint 7",
        "iteration": 7,
        "checkpoint_id": "iteration-7",
        "size_bytes": len(payload),
        "content_type": "application/octet-stream",
        "encoding": "raw",
        "temporary": False,
    }


class ServerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        root = Path(self.temporary_directory.name)
        self.application = create_application(
            state_file=root / "state.jsonl",
            cache_root=root / "artifacts",
            ingest_token=None,
            trusted_proxy_header="X-Observability-User",
        )
        self.client = TestClient(self.application.server)
        self.client.__enter__()

    def tearDown(self) -> None:
        self.client.__exit__(None, None, None)
        self.temporary_directory.cleanup()

    def test_broker_health_root_and_security_headers(self) -> None:
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["presentation"], "grafana")
        self.assertEqual(response.headers["x-content-type-options"], "nosniff")
        self.assertEqual(response.headers["x-frame-options"], "DENY")

        self.assertEqual(self.client.get("/_dash-layout").status_code, 404)
        self.assertEqual(
            self.client.get("/assets/dashboard.css").status_code,
            404,
        )

        health = self.client.get("/healthz")
        self.assertEqual(health.status_code, 200)
        self.assertEqual(health.json()["backend"], "fastapi-jsonl")
        self.assertIsNone(health.json()["database_connected"])
        self.assertEqual(health.json()["connected_experiments"], 0)

    def test_http_event_compatibility_etags_and_fixed_order(self) -> None:
        first = self.client.post("/api/v1/events", json=started(run_id="first"))
        second = self.client.post("/api/v1/events", json=started(run_id="second"))
        self.assertEqual(first.status_code, 201)
        self.assertEqual(second.status_code, 201)
        duplicate = self.client.post("/api/v1/events", json=started(run_id="first"))
        self.assertEqual(duplicate.status_code, 200)
        self.assertTrue(duplicate.json()["duplicate"])

        listing = self.client.get("/api/v1/runs")
        self.assertEqual(
            [item["run_id"] for item in listing.json()["runs"]],
            ["first", "second"],
        )
        etag = listing.headers["etag"]
        unchanged = self.client.get(
            "/api/v1/runs",
            headers={"If-None-Match": etag},
        )
        self.assertEqual(unchanged.status_code, 304)
        self.assertEqual(unchanged.content, b"")

        state = self.client.get("/api/v1/runs/first")
        self.assertEqual(state.status_code, 200)
        self.assertEqual(state.json()["title"], "Telemetry title")
        self.assertEqual(
            state.json()["registration"]["title"],
            "Telemetry title",
        )

    def test_http_authentication_and_malformed_input(self) -> None:
        root = Path(self.temporary_directory.name)
        protected = create_application(
            state_file=None,
            cache_root=root / "protected-artifacts",
            ingest_token="secret",
        )
        with TestClient(protected.server) as client:
            unauthorized = client.post("/api/v1/events", json=started())
            self.assertEqual(unauthorized.status_code, 401)
            accepted = client.post(
                "/api/v1/events",
                json=started(),
                headers={"Authorization": "Bearer secret"},
            )
            self.assertEqual(accepted.status_code, 201)
            malformed = client.post(
                "/api/v1/events",
                content=b'{"broken"',
                headers={
                    "Content-Type": "application/json",
                    "Authorization": "Bearer secret",
                },
            )
            self.assertEqual(malformed.status_code, 400)
            self.assertIn("valid JSON", malformed.json()["error"])

            with self.assertRaises(WebSocketDisconnect):
                with client.websocket_connect(
                    f"/api/v2/experiments/{RUN_UUID}/connect"
                ):
                    pass

    def test_websocket_registration_event_log_catalog_and_disconnect(self) -> None:
        path = f"/api/v2/experiments/{RUN_UUID}/connect"
        with self.client.websocket_connect(path) as socket:
            socket.send_json(registration())
            registered = socket.receive_json()
            self.assertEqual(registered["type"], "registered")
            self.assertFalse(registered["reconnect"])
            self.assertEqual(registered["display_order"], 0)

            socket.send_json({"type": "event", "event": started()})
            event_ack = socket.receive_json()
            self.assertEqual(event_ack["stream"], "event")
            self.assertFalse(event_ack["duplicate"])

            log = {
                "type": "log",
                "sequence": 1,
                "entry": {
                    "timestamp": TIMESTAMP,
                    "level": "warning",
                    "component": "optimizer",
                    "message": "ESS dropped below the demo threshold",
                    "iteration": 1,
                },
            }
            socket.send_json(log)
            self.assertEqual(socket.receive_json()["stream"], "log")

            payload = b"checkpoint"
            socket.send_json(
                {
                    "type": "catalog",
                    "revision": 1,
                    "artifacts": [checkpoint_descriptor(payload)],
                }
            )
            self.assertEqual(socket.receive_json()["stream"], "catalog")
            state = self.application.store.public_state(RUN_UUID)
            assert state is not None
            self.assertTrue(state["connection"]["connected"])
            self.assertEqual(state["title"], "Socket run")
            self.assertEqual(state["logs"]["entries"][0]["message"], log["entry"]["message"])
            self.assertEqual(state["catalog"]["artifacts"][0]["kind"], "peps")

            malformed = json.loads(json.dumps(log))
            malformed["sequence"] = 2
            malformed["entry"]["surprise"] = True
            socket.send_json(malformed)
            error = socket.receive_json()
            self.assertEqual(error["type"], "error")
            self.assertEqual(
                self.application.store.public_state(RUN_UUID)["logs"]["last_sequence"],
                1,
            )

        state = self.application.store.public_state(RUN_UUID)
        assert state is not None
        self.assertFalse(state["connection"]["connected"])

    def test_commands_artifact_download_and_sample_retention(self) -> None:
        path = f"/api/v2/experiments/{RUN_UUID}/connect"
        payload = b"checkpoint-payload"
        descriptor = checkpoint_descriptor(payload)
        with self.client.websocket_connect(path) as socket:
            socket.send_json(registration())
            socket.receive_json()
            socket.send_json(
                {
                    "type": "catalog",
                    "revision": 1,
                    "artifacts": [descriptor],
                }
            )
            socket.receive_json()

            unauthorized = self.client.post(
                f"/api/v1/control/runs/{RUN_UUID}/catalog"
            )
            self.assertEqual(unauthorized.status_code, 401)
            catalog_response = self.client.post(
                f"/api/v1/control/runs/{RUN_UUID}/catalog",
                headers={"X-Observability-User": "researcher"},
            )
            self.assertEqual(catalog_response.status_code, 200)
            self.assertEqual(socket.receive_json()["type"], "request.catalog")

            request_response = self.client.post(
                (
                    f"/api/v1/control/runs/{RUN_UUID}/artifacts/"
                    f"{descriptor['artifact_id']}"
                ),
                headers={"X-Observability-User": "researcher"},
            )
            self.assertEqual(request_response.status_code, 202)
            request = request_response.json()["request"]
            command = socket.receive_json()
            self.assertEqual(command["type"], "request.artifact")
            self.assertEqual(command["request_id"], request["request_id"])
            binary_header = {
                "type": "artifact.data",
                "request_id": request["request_id"],
                **{
                    key: descriptor[key]
                    for key in (
                        "artifact_id",
                        "kind",
                        "label",
                        "iteration",
                        "size_bytes",
                        "content_type",
                        "encoding",
                        "temporary",
                    )
                },
            }
            socket.send_bytes(encode_binary_frame(binary_header, payload))
            artifact_ack = socket.receive_json()
            self.assertEqual(artifact_ack["stream"], "artifact")
            cache_id = artifact_ack["cache_id"]

            download = self.client.get(
                f"/api/v2/artifacts/{RUN_UUID}/{cache_id}"
            )
            self.assertEqual(download.status_code, 200)
            self.assertEqual(download.content, payload)
            self.assertEqual(
                download.headers["x-artifact-sha256"],
                artifact_ack["sha256"],
            )

            subscription_response = self.client.post(
                f"/api/v1/control/runs/{RUN_UUID}/commands/samples-on",
                headers={"X-Observability-User": "researcher"},
            )
            self.assertEqual(subscription_response.status_code, 200)
            subscription = socket.receive_json()
            self.assertEqual(subscription["type"], "subscribe.samples")
            self.assertTrue(subscription["enabled"])
            for iteration in range(1, 5):
                sample_payload = bytes([iteration]) * 4_194_304
                sample_header = {
                    "type": "artifact.data",
                    "request_id": None,
                    "artifact_id": f"samples-{iteration}",
                    "kind": "samples",
                    "label": f"Samples {iteration}",
                    "iteration": iteration,
                    "size_bytes": 4_194_304,
                    "content_type": "application/octet-stream",
                    "encoding": "raw",
                    "temporary": True,
                    "shape": [4096, 32, 32],
                    "dtype": "u8",
                }
                socket.send_bytes(
                    encode_binary_frame(sample_header, sample_payload)
                )
                self.assertEqual(socket.receive_json()["stream"], "artifact")

            state = self.application.store.public_state(RUN_UUID)
            assert state is not None
            samples = [
                item
                for item in state["cached_artifacts"]
                if item["kind"] == "samples"
            ]
            self.assertEqual(
                [item["iteration"] for item in samples],
                [2, 3, 4],
            )
            self.assertEqual(len(state["cached_artifacts"]), 4)

    def test_reconnect_replaces_connection_and_preserves_display_order(self) -> None:
        path = f"/api/v2/experiments/{RUN_UUID}/connect"
        with self.client.websocket_connect(path) as first:
            first.send_json(registration())
            first_registered = first.receive_json()
            with self.client.websocket_connect(path) as second:
                second.send_json(registration(title="Updated title"))
                second_registered = second.receive_json()
                self.assertTrue(second_registered["reconnect"])
                self.assertEqual(
                    second_registered["display_order"],
                    first_registered["display_order"],
                )
                state = self.application.store.public_state(RUN_UUID)
                assert state is not None
                self.assertEqual(
                    state["connection"]["connection_id"],
                    second_registered["connection_id"],
                )
                self.assertEqual(state["title"], "Updated title")
                closed = first.receive()
                self.assertEqual(closed["type"], "websocket.close")
                self.assertEqual(closed["code"], 4001)

    def test_websocket_identity_conflict_does_not_replace_live_provider(self) -> None:
        path = f"/api/v2/experiments/{RUN_UUID}/connect"
        with self.client.websocket_connect(path) as first:
            first.send_json(registration())
            accepted = first.receive_json()
            with self.client.websocket_connect(path) as conflicting:
                conflicting.send_json(registration(run_id="different"))
                error = conflicting.receive_json()
                self.assertEqual(error["type"], "error")
                with self.assertRaises(WebSocketDisconnect):
                    conflicting.receive_json()
            state = self.application.store.public_state(RUN_UUID)
            assert state is not None
            self.assertEqual(
                state["connection"]["connection_id"],
                accepted["connection_id"],
            )


if __name__ == "__main__":
    unittest.main()
