#!/usr/bin/env python3
"""Live Uvicorn checks for the persistent synthetic experiment providers."""

from __future__ import annotations

import asyncio
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import socket
import tempfile
from threading import Thread
import time
import unittest

import uvicorn

from demo_producer import SAMPLE_BYTES, run_demo
from protocol import validate_event, validate_registration_message
from server import create_application


class LiveServer:
    def __init__(self, application) -> None:
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind(("127.0.0.1", 0))
        self.socket.listen(128)
        self.port = self.socket.getsockname()[1]
        config = uvicorn.Config(
            application.server,
            host="127.0.0.1",
            port=self.port,
            access_log=False,
            log_level="error",
        )
        self.server = uvicorn.Server(config)
        self.thread = Thread(
            target=self.server.run,
            kwargs={"sockets": [self.socket]},
            daemon=True,
        )

    def __enter__(self) -> LiveServer:
        self.thread.start()
        deadline = time.monotonic() + 5
        while not self.server.started:
            if time.monotonic() >= deadline:
                raise RuntimeError("test Uvicorn server did not start")
            time.sleep(0.01)
        return self

    def __exit__(self, *_args) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5)
        self.socket.close()
        if self.thread.is_alive():
            raise RuntimeError("test Uvicorn server did not stop")


class DemoProducerTests(unittest.TestCase):
    def test_three_providers_keep_registration_order_and_populate_all_surfaces(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            application = create_application(
                state_file=root / "state.jsonl",
                cache_root=root / "artifacts",
                ingest_token="test-token",
            )
            event_log = root / "provider.jsonl"
            with LiveServer(application) as server:
                with redirect_stdout(StringIO()):
                    providers = asyncio.run(
                        run_demo(
                            server_url=f"ws://127.0.0.1:{server.port}",
                            token="test-token",
                            run_count=3,
                            total_iterations=4,
                            interval=0.01,
                            seed=17,
                            session="integration",
                            linger=0,
                            event_log=event_log,
                        )
                    )

            summaries = application.store.summaries()
            self.assertEqual(
                [item["run_uuid"] for item in summaries],
                [provider.run_uuid for provider in providers],
            )
            self.assertEqual(
                [item["display_order"] for item in summaries],
                [0, 1, 2],
            )
            self.assertTrue(
                all(item["status"] == "completed" for item in summaries)
            )
            self.assertTrue(all(not item["connected"] for item in summaries))

            for provider in providers:
                state = application.store.public_state(provider.run_uuid)
                assert state is not None
                self.assertEqual(state["current_iteration"], 4)
                self.assertEqual(state["registration"]["parameters"]["samples_per_iteration"], 4096)
                self.assertGreater(len(state["logs"]["entries"]), 4)
                sample_descriptors = [
                    item
                    for item in state["catalog"]["artifacts"]
                    if item["kind"] == "samples"
                ]
                self.assertEqual(
                    [item["iteration"] for item in sample_descriptors],
                    [2, 3, 4],
                )
                self.assertTrue(
                    all(item["size_bytes"] == SAMPLE_BYTES for item in sample_descriptors)
                )
                kinds = {
                    item["kind"] for item in state["catalog"]["artifacts"]
                }
                self.assertIn("peps", kinds)
                self.assertIn("double_layer_environment", kinds)
                self.assertIn("log", kinds)

            records = [
                json.loads(line)
                for line in event_log.read_text(encoding="utf-8").splitlines()
            ]
            registrations = [
                validate_registration_message(item["provider_message"])
                for item in records
                if item["provider_message"].get("type") == "register"
            ]
            events = [
                validate_event(item["provider_message"]["event"])
                for item in records
                if item["provider_message"].get("type") == "event"
            ]
            self.assertEqual(len(registrations), 3)
            self.assertEqual(
                sum(event["type"] == "run.finished" for event in events),
                3,
            )
            self.assertEqual(
                {item["run_uuid"] for item in registrations},
                {provider.run_uuid for provider in providers},
            )


if __name__ == "__main__":
    unittest.main()
