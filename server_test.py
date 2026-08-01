#!/usr/bin/env python3
"""HTTP, WebSocket, command, and artifact broker regression tests."""

from __future__ import annotations

import json
from pathlib import Path
import re
import tempfile
import unittest
import uuid

from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from protocol import encode_binary_frame
from server import _relative_window_from, create_application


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

    def test_relative_window_is_sized_to_the_data_and_has_a_floor(self) -> None:
        minute = 60_000
        now = 1_700_000_000_000.0
        # No data yet, so fall back to the floor rather than an empty range.
        self.assertEqual(_relative_window_from(None, now), "now-10m")
        # Younger than the floor still gets the floor, so a fresh cycle is not
        # squeezed into a sliver at the right edge.
        self.assertEqual(_relative_window_from(now - 2 * minute, now), "now-10m")
        # Older data widens the window to cover all of it.
        self.assertEqual(_relative_window_from(now - 30 * minute, now), "now-31m")
        self.assertEqual(_relative_window_from(now - 600 * minute, now), "now-601m")

    def test_dashboard_entry_redirects_with_a_live_relative_window(self) -> None:
        def target(location: str) -> tuple[str, str, int]:
            path, _, query = location.partition("?")
            match = re.search(r"(?:^|&)from=now-(\d+)m(?:&|$)", query)
            self.assertIsNotNone(match, query)
            return path, query, int(match.group(1))

        empty = self.client.get("/home", follow_redirects=False)
        self.assertEqual(empty.status_code, 302)
        self.assertEqual(
            empty.headers["location"],
            "/d/run-overview/run-overview?from=now-10m&to=now",
        )

        self.client.post("/api/v1/events", json=started(run_id="later"))
        path, query, minutes = target(
            self.client.get("/home", follow_redirects=False).headers["location"]
        )
        self.assertEqual(path, "/d/run-overview/run-overview")
        self.assertTrue(query.endswith("&to=now"), query)
        # The fixture timestamp is in the past, so the window must exceed the
        # floor to reach it.
        self.assertGreater(minutes, 10)

        # A supplied range is replaced, and other variables are carried through.
        view = self.client.get(
            "/view/run-logs?var-run=abc&from=now-30d&to=now-1d",
            follow_redirects=False,
        )
        self.assertEqual(view.status_code, 302)
        path, query, _ = target(view.headers["location"])
        self.assertEqual(path, "/d/run-logs/run-logs")
        self.assertTrue(query.startswith("var-run=abc&from=now-"), query)
        self.assertTrue(query.endswith("&to=now"), query)
        self.assertNotIn("now-30d", query)
        self.assertNotIn("now-1d", query)

        prefixed = self.client.get(
            "/view/run-logs",
            headers={"X-Forwarded-Prefix": "/proxy/8080"},
            follow_redirects=False,
        )
        path, _, _ = target(prefixed.headers["location"])
        self.assertEqual(path, "/proxy/8080/d/run-logs/run-logs")

        for spoofed in ("//grafana.example", "/proxy/../../etc", "/pro xy"):
            response = self.client.get(
                "/view/run-logs",
                headers={"X-Forwarded-Prefix": spoofed},
                follow_redirects=False,
            )
            path, _, _ = target(response.headers["location"])
            self.assertEqual(path, "/d/run-logs/run-logs")

        unknown = self.client.get("/view/run-secrets", follow_redirects=False)
        self.assertEqual(unknown.status_code, 404)

        head = self.client.head("/home", follow_redirects=False)
        self.assertEqual(head.status_code, 302)
        path, _, _ = target(head.headers["location"])
        self.assertEqual(path, "/d/run-overview/run-overview")

    def test_forget_runs_requires_the_control_token_not_a_proxy_header(
        self,
    ) -> None:
        application = create_application(
            state_file=Path(self.temporary_directory.name) / "forget.jsonl",
            cache_root=Path(self.temporary_directory.name) / "forget-artifacts",
            ingest_token=None,
            control_token="control-secret",
            trusted_proxy_header="X-Observability-User",
        )
        with TestClient(application.server) as client:
            client.post("/api/v1/events", json=started(run_id="first"))
            client.post("/api/v1/events", json=started(run_id="second"))
            self.assertEqual(len(client.get("/api/v1/runs").json()["runs"]), 2)

            # Caddy stamps this header on every public /broker request, so it
            # must not be enough on its own to clear the run list.
            spoofed = client.post(
                "/api/v1/control/forget-runs",
                headers={"X-Observability-User": "grafana"},
            )
            self.assertEqual(spoofed.status_code, 401)
            self.assertEqual(client.post("/api/v1/control/forget-runs").status_code, 401)
            self.assertEqual(
                client.post(
                    "/api/v1/control/forget-runs",
                    headers={"Authorization": "Bearer wrong"},
                ).status_code,
                401,
            )
            self.assertEqual(len(client.get("/api/v1/runs").json()["runs"]), 2)

            accepted = client.post(
                "/api/v1/control/forget-runs",
                headers={"Authorization": "Bearer control-secret"},
            )
            self.assertEqual(accepted.status_code, 200)
            self.assertEqual(accepted.json()["forgotten"], 2)
            self.assertEqual(client.get("/api/v1/runs").json()["runs"], [])

            # A fresh session after the reset must not collide with the
            # display order the forgotten runs used.
            client.post("/api/v1/events", json=started(run_id="third"))
            runs = client.get("/api/v1/runs").json()["runs"]
            self.assertEqual([item["run_id"] for item in runs], ["third"])
            self.assertGreaterEqual(runs[0]["display_order"], 2)

    def test_a_rejected_event_reports_its_own_reason_not_a_parse_error(
        self,
    ) -> None:
        # Every store error descends from EventError, which is a ValueError, so
        # ingesting inside the JSON parse handler reported a stale sequence as
        # malformed JSON and hid the real reason from the provider.
        self.assertEqual(
            self.client.post(
                "/api/v1/events",
                json=started(run_id="stale", sequence=5),
            ).status_code,
            201,
        )
        conflict = self.client.post(
            "/api/v1/events",
            json=started(run_id="stale", sequence=2),
        )
        self.assertEqual(conflict.status_code, 409)
        self.assertIn("sequence", conflict.json()["error"])
        # A body that really is malformed still reports a parse failure.
        malformed = self.client.post(
            "/api/v1/events",
            content=b"{not json",
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(malformed.status_code, 400)
        self.assertEqual(
            malformed.json()["error"],
            "request body is not valid JSON",
        )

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
