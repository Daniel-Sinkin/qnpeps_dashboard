#!/usr/bin/env python3
"""Protocol and state-reducer regression tests."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
import uuid

from protocol import (
    DashboardStore,
    EventConflict,
    EventError,
    PersistenceError,
    StoreCapacityError,
    decode_binary_frame,
    encode_binary_frame,
    validate_artifact_descriptor,
    validate_catalog_message,
    validate_event,
    validate_log_entry,
    validate_registration_message,
)


TIMESTAMP = "2026-07-24T12:00:00Z"
RUN_UUID = "18ef7c21-9c0f-451d-a488-a554db595e5d"


def packet(
    sequence: int,
    event_type: str,
    data: dict,
    *,
    run_id: str = "test-run",
    iteration: int | None = None,
    allocation_id: str | None = None,
    **updates,
) -> dict:
    event = {
        "schema_version": 1,
        "run_id": run_id,
        "sequence": sequence,
        "timestamp": TIMESTAMP,
        "type": event_type,
        "component": "test",
        "level": "info",
        "data": data,
    }
    if iteration is not None:
        event["iteration"] = iteration
    if allocation_id is not None:
        event["allocation_id"] = allocation_id
    event.update(updates)
    return event


def started(sequence: int = 1, *, run_id: str = "test-run") -> dict:
    return packet(
        sequence,
        "run.started",
        {
            "title": "Test run",
            "expected_iterations": 10,
            "core_hour_budget": 100.0,
            "metadata": {"shape": "small"},
        },
        run_id=run_id,
        tags={"site": "local"},
    )


def registration(
    *,
    run_uuid: str = RUN_UUID,
    run_id: str = "registered-run",
    title: str = "Registered run",
) -> dict:
    return {
        "type": "register",
        "protocol_version": 2,
        "run_uuid": run_uuid,
        "run_id": run_id,
        "registration": {
            "title": title,
            "description": "A test registration",
            "parameters": {"lattice": [32, 32], "bond_dimension": 7},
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
                "library_git_sha": "0123456789abcdef",
                "cuda": "13.0",
                "julia": "1.11.5",
                "driver": "580.65",
                "dependencies": {"CUDA.jl": "5.8.2"},
            },
            "sample_retention_iterations": 3,
        },
    }


def sample_descriptor(iteration: int = 7) -> dict:
    return {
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


class ValidationTests(unittest.TestCase):
    def test_normalizes_a_valid_event_without_aliasing_input(self) -> None:
        raw = started()
        event = validate_event(raw)
        self.assertEqual(event["run_id"], "test-run")
        self.assertEqual(event["tags"], {"site": "local"})
        raw["data"]["metadata"]["shape"] = "changed"
        self.assertEqual(event["data"]["metadata"]["shape"], "small")

    def test_rejects_unknown_envelope_and_known_data_fields(self) -> None:
        raw = started()
        raw["surprise"] = True
        with self.assertRaisesRegex(EventError, "unknown field surprise"):
            validate_event(raw)

        raw = started()
        raw["data"]["expected_iteration"] = raw["data"].pop("expected_iterations")
        with self.assertRaisesRegex(EventError, "unknown field expected_iteration"):
            validate_event(raw)

    def test_rejects_nonfinite_numbers_and_naive_timestamps(self) -> None:
        raw = started()
        raw["data"]["core_hour_budget"] = float("nan")
        with self.assertRaisesRegex(EventError, "finite"):
            validate_event(raw)

        raw = started()
        raw["data"]["metadata"]["huge"] = 10**400
        with self.assertRaisesRegex(EventError, "finite"):
            validate_event(raw)

        raw = started()
        raw["data"]["title"] = "\ud800"
        with self.assertRaisesRegex(EventError, "Unicode"):
            validate_event(raw)

        raw = started()
        raw["timestamp"] = "2026-07-24T12:00:00"
        with self.assertRaisesRegex(EventError, "timezone"):
            validate_event(raw)

    def test_requires_correlations_for_specialized_events(self) -> None:
        with self.assertRaisesRegex(EventError, "requires iteration"):
            validate_event(packet(1, "progress.sample", {"energy": -1.0}))
        with self.assertRaisesRegex(EventError, "requires allocation_id"):
            validate_event(
                packet(
                    1,
                    "allocation.started",
                    {"note": "start"},
                )
            )

    def test_accepts_custom_dotted_events_as_generic_activity(self) -> None:
        event = validate_event(
            packet(
                1,
                "solver.panel_ready",
                {"rank": 17, "labels": ["q1", "p8"]},
            )
        )
        self.assertEqual(event["type"], "solver.panel_ready")


class ReducerTests(unittest.TestCase):
    def test_reduces_full_lifecycle_and_exact_summary_fields(self) -> None:
        store = DashboardStore(max_points=8)
        store.ingest(started())
        store.ingest(
            packet(
                2,
                "allocation.started",
                {
                    "note": "Main allocation",
                    "nodes": 2,
                    "gpus_per_node": 4,
                    "accelerator": "A100",
                    "peak_fp32_tflops": 156.0,
                },
                allocation_id="alloc-1",
            )
        )
        store.ingest(
            packet(
                3,
                "progress.sample",
                {
                    "iteration_seconds": 20.0,
                    "energy": -0.4,
                    "energy_moving_average": -0.38,
                    "ess_percent": 70.0,
                    "gpu_tflops": 40.0,
                    "gpu_tpp_percent": 25.6,
                    "phase": "Sampling",
                },
                iteration=1,
                allocation_id="alloc-1",
            )
        )
        store.ingest(
            packet(
                4,
                "progress.sample",
                {
                    "iteration_seconds": 12.0,
                    "energy": -0.5,
                    "energy_moving_average": -0.45,
                    "ess_percent": 40.0,
                    "phase": "Energy",
                },
                iteration=2,
                allocation_id="alloc-1",
            )
        )
        store.ingest(
            packet(
                5,
                "checkpoint.saved",
                {"note": "saved"},
                iteration=2,
                allocation_id="alloc-1",
            )
        )
        store.ingest(
            packet(
                6,
                "incident.recorded",
                {
                    "category": "stall",
                    "count": 2,
                    "duration_seconds": 30.0,
                    "note": "filesystem wait",
                },
                iteration=2,
                allocation_id="alloc-1",
            )
        )
        store.ingest(
            packet(
                7,
                "allocation.finished",
                {
                    "outcome": "completed",
                    "note": "Main allocation",
                    "core_hours": 14.5,
                },
                allocation_id="alloc-1",
            )
        )
        store.ingest(
            packet(
                8,
                "run.finished",
                {"outcome": "completed", "note": "done"},
            )
        )

        run = store.get("test-run")
        assert run is not None
        public = run.public_state()
        self.assertEqual(public["status"], "completed")
        self.assertEqual(public["current_iteration"], 2)
        self.assertEqual(public["progress_percent"], 20.0)
        self.assertEqual(public["core_hours_spent"], 14.5)
        self.assertEqual(public["hardware"]["accelerator"], "A100")
        self.assertEqual(public["checkpoints"]["count"], 1)
        self.assertEqual(public["checkpoints"]["latest"]["iteration"], 2)
        self.assertEqual(public["iteration_timing"]["shortest"]["seconds"], 12.0)
        self.assertEqual(public["iteration_timing"]["longest"]["seconds"], 20.0)
        self.assertEqual(public["ess"]["lowest"]["value"], 40.0)
        self.assertEqual(public["ess"]["highest"]["value"], 70.0)
        self.assertEqual(public["incidents"]["stall"], 2)
        self.assertEqual(public["incidents"]["wasted_node_seconds"], 30.0)
        self.assertEqual(public["metrics"]["phase"], "Energy")

    def test_latest_retry_is_idempotent_and_other_old_sequences_conflict(self) -> None:
        store = DashboardStore()
        event = started()
        run, duplicate = store.ingest(event)
        self.assertFalse(duplicate)
        revision = store.revision

        retry_run, duplicate = store.ingest(json.loads(json.dumps(event)))
        self.assertTrue(duplicate)
        self.assertIs(retry_run, run)
        self.assertEqual(store.revision, revision)

        changed = started()
        changed["data"]["title"] = "Conflicting title"
        with self.assertRaises(EventConflict):
            store.ingest(changed)

        with self.assertRaises(EventConflict):
            store.ingest(packet(0, "heartbeat", {}))

    def test_rejects_backwards_progress_and_events_after_terminal(self) -> None:
        store = DashboardStore()
        store.ingest(started())
        store.ingest(
            packet(2, "progress.sample", {"energy": -0.2}, iteration=4)
        )
        with self.assertRaisesRegex(EventConflict, "backwards"):
            store.ingest(
                packet(3, "progress.sample", {"energy": -0.3}, iteration=3)
            )

        store.ingest(
            packet(3, "run.finished", {"outcome": "completed", "note": "done"})
        )
        with self.assertRaisesRegex(EventConflict, "terminal"):
            store.ingest(packet(4, "heartbeat", {"status": "running"}))

    def test_bounded_series_preserves_all_time_extrema(self) -> None:
        store = DashboardStore(max_points=2)
        store.ingest(started())
        store.ingest(
            packet(2, "progress.sample", {"ess_percent": 99.0}, iteration=1)
        )
        store.ingest(
            packet(3, "progress.sample", {"ess_percent": 25.0}, iteration=2)
        )
        store.ingest(
            packet(4, "progress.sample", {"ess_percent": 60.0}, iteration=3)
        )

        run = store.get("test-run")
        assert run is not None
        public = run.public_state()
        self.assertEqual([point["iteration"] for point in public["ess"]["points"]], [2, 3])
        self.assertEqual(public["ess"]["dropped_points"], 1)
        self.assertEqual(public["ess"]["highest"]["value"], 99.0)
        self.assertEqual(public["ess"]["lowest"]["value"], 25.0)

    def test_invalid_first_transition_does_not_create_a_run(self) -> None:
        store = DashboardStore()
        with self.assertRaisesRegex(EventConflict, "no matching start"):
            store.ingest(
                packet(
                    1,
                    "allocation.finished",
                    {"outcome": "failed", "core_hours": 1.0},
                    allocation_id="missing",
                )
            )
        self.assertEqual(len(store.runs), 0)
        self.assertEqual(store.revision, 0)

    def test_run_capacity_is_explicit(self) -> None:
        store = DashboardStore(max_runs=1)
        store.ingest(started(run_id="first"))
        with self.assertRaises(StoreCapacityError):
            store.ingest(started(run_id="second"))


class ProviderProtocolTests(unittest.TestCase):
    def test_registration_normalizes_metadata_and_rejects_unknown_fields(self) -> None:
        raw = registration()
        normalized = validate_registration_message(raw)
        self.assertEqual(normalized["run_uuid"], RUN_UUID)
        self.assertEqual(
            normalized["registration"]["hardware"]["gpu_model"],
            "GH200",
        )
        self.assertEqual(
            normalized["registration"]["software"]["dependencies"],
            {"CUDA.jl": "5.8.2"},
        )
        raw["registration"]["surprise"] = True
        with self.assertRaisesRegex(EventError, "unknown field surprise"):
            validate_registration_message(raw)

    def test_run_order_is_first_registration_order_and_never_telemetry_order(self) -> None:
        store = DashboardStore()
        identifiers = [str(uuid.uuid4()) for _ in range(3)]
        for index, run_uuid in enumerate(identifiers):
            store.register(
                registration(
                    run_uuid=run_uuid,
                    run_id=f"run-{index}",
                    title=f"Run {index}",
                )
            )
        for index in (2, 0, 1):
            store.ingest(
                started(run_id=f"run-{index}"),
                bound_uuid=identifiers[index],
            )
            store.ingest(
                packet(
                    2,
                    "progress.sample",
                    {"energy": -0.1 * index},
                    run_id=f"run-{index}",
                    iteration=1,
                ),
                bound_uuid=identifiers[index],
            )

        self.assertEqual(
            [item["run_uuid"] for item in store.summaries()],
            identifiers,
        )
        updated = registration(
            run_uuid=identifiers[1],
            run_id="run-1",
            title="Renamed in place",
        )
        _run, reconnect = store.register(updated)
        self.assertTrue(reconnect)
        self.assertEqual(
            [item["run_uuid"] for item in store.summaries()],
            identifiers,
        )
        self.assertEqual(store.summaries()[1]["title"], "Renamed in place")

    def test_registration_identity_conflicts_are_rejected(self) -> None:
        store = DashboardStore()
        store.register(registration())
        with self.assertRaisesRegex(EventConflict, "different run_id"):
            store.register(registration(run_id="other-run"))
        with self.assertRaisesRegex(EventConflict, "different UUID"):
            store.register(
                registration(
                    run_uuid=str(uuid.uuid4()),
                    run_id="registered-run",
                )
            )

    def test_log_and_catalog_streams_are_sequenced_and_idempotent(self) -> None:
        store = DashboardStore(max_logs=2)
        store.register(registration())
        first_log = {
            "type": "log",
            "sequence": 1,
            "entry": {
                "timestamp": TIMESTAMP,
                "level": "info",
                "component": "optimizer",
                "message": "started",
                "iteration": 1,
            },
        }
        self.assertEqual(validate_log_entry(first_log)["sequence"], 1)
        _run, duplicate = store.ingest_log(RUN_UUID, first_log)
        self.assertFalse(duplicate)
        _run, duplicate = store.ingest_log(RUN_UUID, first_log)
        self.assertTrue(duplicate)
        for sequence in (2, 3):
            message = json.loads(json.dumps(first_log))
            message["sequence"] = sequence
            message["entry"]["message"] = f"log {sequence}"
            store.ingest_log(RUN_UUID, message)
        state = store.public_state(RUN_UUID)
        assert state is not None
        self.assertEqual(
            [item["sequence"] for item in state["logs"]["entries"]],
            [2, 3],
        )
        self.assertEqual(state["logs"]["dropped_entries"], 1)

        catalog = {
            "type": "catalog",
            "revision": 1,
            "artifacts": [sample_descriptor()],
        }
        self.assertEqual(
            validate_catalog_message(catalog)["artifacts"][0]["kind"],
            "samples",
        )
        store.ingest_catalog(RUN_UUID, catalog)
        _run, duplicate = store.ingest_catalog(RUN_UUID, catalog)
        self.assertTrue(duplicate)
        changed = json.loads(json.dumps(catalog))
        changed["artifacts"][0]["label"] = "conflict"
        with self.assertRaises(EventConflict):
            store.ingest_catalog(RUN_UUID, changed)

    def test_standard_sample_shape_and_binary_envelope_are_exact(self) -> None:
        descriptor = sample_descriptor()
        normalized = validate_artifact_descriptor(descriptor)
        self.assertEqual(normalized["size_bytes"], 4096 * 32 * 32)
        payload = bytes(4_194_304)
        header = {
            "type": "artifact.data",
            "request_id": None,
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
                    "shape",
                    "dtype",
                )
            },
        }
        frame = encode_binary_frame(header, payload)
        decoded_header, decoded_payload = decode_binary_frame(
            frame,
            max_payload_bytes=4_194_304,
        )
        self.assertEqual(decoded_header["shape"], [4096, 32, 32])
        self.assertEqual(len(decoded_payload), 4_194_304)

        invalid = sample_descriptor()
        invalid["shape"] = [4095, 32, 32]
        with self.assertRaisesRegex(EventError, "shape"):
            validate_artifact_descriptor(invalid)
        invalid = sample_descriptor()
        del invalid["iteration"]
        with self.assertRaisesRegex(EventError, "iteration"):
            validate_artifact_descriptor(invalid)

    def test_binary_decoder_rejects_truncation_size_and_payload_limits(self) -> None:
        with self.assertRaisesRegex(EventError, "truncated"):
            decode_binary_frame(b"\x00\x00", max_payload_bytes=20)
        descriptor = {
            "artifact_id": "checkpoint-1",
            "kind": "checkpoint",
            "label": "Checkpoint",
            "size_bytes": 4,
            "content_type": "application/octet-stream",
            "encoding": "raw",
            "temporary": False,
        }
        header = {"type": "artifact.data", "request_id": None, **descriptor}
        frame = encode_binary_frame(header, b"data")
        with self.assertRaisesRegex(EventError, "configured limit"):
            decode_binary_frame(frame, max_payload_bytes=3)
        corrupt = bytearray(frame)
        header_size = int.from_bytes(corrupt[:4], "big")
        raw_header = json.loads(corrupt[4 : 4 + header_size])
        raw_header["size_bytes"] = 5
        encoded = json.dumps(raw_header, separators=(",", ":")).encode()
        corrupt = len(encoded).to_bytes(4, "big") + encoded + b"data"
        with self.assertRaisesRegex(EventError, "payload size"):
            decode_binary_frame(bytes(corrupt), max_payload_bytes=20)

    def test_request_and_cache_state_complete_together(self) -> None:
        store = DashboardStore()
        store.register(registration())
        store.set_connected(
            RUN_UUID,
            connection_id=str(uuid.uuid4()),
            connected_at=TIMESTAMP,
        )
        catalog = {
            "type": "catalog",
            "revision": 1,
            "artifacts": [sample_descriptor()],
        }
        store.ingest_catalog(RUN_UUID, catalog)
        request = store.create_artifact_request(RUN_UUID, "samples-7")
        store.update_request(RUN_UUID, request["request_id"], status="sent")
        cache_id = str(uuid.uuid4())
        store.record_cached_artifact(
            RUN_UUID,
            {
                "cache_id": cache_id,
                "request_id": request["request_id"],
                **sample_descriptor(),
                "relative_path": f"{RUN_UUID}/{cache_id}-samples-7.bin",
                "sha256": "0" * 64,
                "received_at": TIMESTAMP,
            },
        )
        state = store.public_state(RUN_UUID)
        assert state is not None
        self.assertEqual(state["requests"][0]["status"], "cached")
        self.assertEqual(state["requests"][0]["cache_id"], cache_id)
        self.assertEqual(state["cached_artifacts"][0]["size_bytes"], 4_194_304)


class PersistenceTests(unittest.TestCase):
    class FakeJournal:
        def __init__(self) -> None:
            self.items: list[dict] = []
            self.snapshots: dict[str, dict] = {}

        def append(self, record: dict) -> None:
            self.items.append(json.loads(json.dumps(record)))

        def records(self) -> list[dict]:
            return json.loads(json.dumps(self.items))

        def upsert_snapshot(self, state: dict) -> None:
            self.snapshots[state["run_uuid"]] = json.loads(json.dumps(state))

    def test_external_journal_replays_and_publishes_disconnected_snapshot(
        self,
    ) -> None:
        journal = self.FakeJournal()
        store = DashboardStore(journal=journal)
        store.register(registration())
        store.set_connected(
            RUN_UUID,
            connection_id=str(uuid.uuid4()),
            connected_at=TIMESTAMP,
        )
        store.ingest(
            started(run_id="registered-run"),
            bound_uuid=RUN_UUID,
        )
        self.assertTrue(journal.snapshots[RUN_UUID]["connected"])
        self.assertEqual(
            [item["record_type"] for item in journal.items],
            ["registration", "event"],
        )

        restored = DashboardStore(journal=journal)
        state = restored.public_state(RUN_UUID)
        assert state is not None
        self.assertFalse(state["connection"]["connected"])
        self.assertFalse(journal.snapshots[RUN_UUID]["connected"])
        self.assertEqual(state["sequence"], 1)

    def test_file_and_external_journal_are_mutually_exclusive(self) -> None:
        with self.assertRaisesRegex(ValueError, "mutually exclusive"):
            DashboardStore(
                state_file=Path("state.jsonl"),
                journal=self.FakeJournal(),
            )

    def test_replay_restores_state_without_reappending(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "events.jsonl"
            store = DashboardStore(state_file=state_file)
            store.ingest(started())
            store.ingest(
                packet(
                    2,
                    "progress.sample",
                    {"energy": -0.6, "ess_percent": 88.0},
                    iteration=1,
                )
            )
            lines_before = state_file.read_text(encoding="utf-8").splitlines()

            restored = DashboardStore(state_file=state_file)
            run = restored.get("test-run")
            assert run is not None
            self.assertEqual(run.current_iteration, 1)
            self.assertEqual(restored.revision, 3)
            self.assertEqual(
                state_file.read_text(encoding="utf-8").splitlines(),
                lines_before,
            )

    def test_corrupt_cache_stops_startup(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "events.jsonl"
            state_file.write_text('{"not":"an event"}\n', encoding="utf-8")
            with self.assertRaisesRegex(PersistenceError, "line 1"):
                DashboardStore(state_file=state_file)

    def test_provider_state_replays_with_order_and_ephemeral_state_reset(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "state.jsonl"
            store = DashboardStore(state_file=state_file)
            second_uuid = str(uuid.uuid4())
            store.register(registration())
            store.register(
                registration(
                    run_uuid=second_uuid,
                    run_id="second-run",
                    title="Second",
                )
            )
            store.set_connected(
                RUN_UUID,
                connection_id=str(uuid.uuid4()),
                connected_at=TIMESTAMP,
            )
            store.ingest_log(
                RUN_UUID,
                {
                    "type": "log",
                    "sequence": 1,
                    "entry": {
                        "timestamp": TIMESTAMP,
                        "level": "warning",
                        "component": "runtime",
                        "message": "retained",
                    },
                },
            )
            store.ingest_catalog(
                RUN_UUID,
                {
                    "type": "catalog",
                    "revision": 1,
                    "artifacts": [sample_descriptor()],
                },
            )
            request = store.create_artifact_request(RUN_UUID, "samples-7")
            store.update_request(
                RUN_UUID,
                request["request_id"],
                status="sent",
            )
            store.set_sample_subscription(RUN_UUID, enabled=True)

            restored = DashboardStore(state_file=state_file)
            state = restored.public_state(RUN_UUID)
            assert state is not None
            self.assertEqual(
                [item["run_uuid"] for item in restored.summaries()],
                [RUN_UUID, second_uuid],
            )
            self.assertEqual(state["logs"]["entries"][0]["message"], "retained")
            self.assertEqual(state["catalog"]["revision"], 1)
            self.assertFalse(state["connection"]["connected"])
            self.assertFalse(state["sample_subscription"]["enabled"])
            self.assertEqual(state["requests"][0]["status"], "disconnected")


if __name__ == "__main__":
    unittest.main()
