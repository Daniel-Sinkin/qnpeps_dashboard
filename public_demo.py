#!/usr/bin/env python3
"""Send three concurrent synthetic experiments through the public HTTP API."""

from __future__ import annotations

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import math
import os
import random
import threading
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen


DEFAULT_DURATION_SECONDS = 10 * 60
DEFAULT_INTERVAL_SECONDS = 5.0
DEFAULT_CHECKPOINT_INTERVAL_SECONDS = 2.0
PRINT_LOCK = threading.Lock()

ENERGY_DECAY_RATE = 4.2
ENERGY_RELAXATION_ITERATIONS = 18.0
ENERGY_SPREAD_FRACTION = 0.04
ENERGY_CONVERGED_SPREAD_FRACTION = 0.25
ENERGY_AVERAGE_WINDOW = 24
PRESETS = [
    {
        "slug": "jureca-l16d7",
        "title": "JURECA L16D7",
        "system": "JURECA-DC",
        "accelerator": "A100 40GB",
        "nodes": 1,
        "gpus_per_node": 4,
        "memory_gib": 40.0,
        "memory_fraction": 0.765,
        "energy_start": -0.12,
        "energy_gain": 0.56,
        "iteration_seconds": 240.0,
        "budget": 12_000.0,
    },
    {
        "slug": "jupiter-l16d12",
        "title": "JUPITER L16D12",
        "system": "JUPITER Booster",
        "accelerator": "GH200",
        "nodes": 4,
        "gpus_per_node": 4,
        "memory_gib": 96.0,
        "memory_fraction": 0.812,
        "energy_start": -0.18,
        "energy_gain": 0.64,
        "iteration_seconds": 520.0,
        "budget": 48_000.0,
    },
    {
        "slug": "jupiter-l32d7",
        "title": "JUPITER L32D7",
        "system": "JUPITER Booster",
        "accelerator": "GH200",
        "nodes": 8,
        "gpus_per_node": 4,
        "memory_gib": 96.0,
        "memory_fraction": 0.694,
        "energy_start": -0.24,
        "energy_gain": 0.72,
        "iteration_seconds": 330.0,
        "budget": 80_000.0,
    },
]


def utc_timestamp() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def log(message: str) -> None:
    with PRINT_LOCK:
        print(message, flush=True)


class EventSender:
    def __init__(
        self,
        *,
        endpoint: str,
        token: str,
        run_id: str,
        component: str,
        timeout: float,
    ) -> None:
        self.endpoint = endpoint
        self.token = token
        self.run_id = run_id
        self.component = component
        self.timeout = timeout
        self.sequence = 0

    def send(
        self,
        event_type: str,
        data: dict[str, Any],
        *,
        component: str | None = None,
        level: str = "info",
        iteration: int | None = None,
        allocation_id: str | None = None,
    ) -> dict[str, Any]:
        self.sequence += 1
        event: dict[str, Any] = {
            "schema_version": 1,
            "run_id": self.run_id,
            "sequence": self.sequence,
            "timestamp": utc_timestamp(),
            "type": event_type,
            "component": component or self.component,
            "level": level,
            "data": data,
        }
        if iteration is not None:
            event["iteration"] = iteration
        if allocation_id is not None:
            event["allocation_id"] = allocation_id
        self._post_with_retries(event)
        return event

    def _post_with_retries(self, event: dict[str, Any]) -> None:
        payload = json.dumps(
            event,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        last_error: Exception | None = None
        for attempt in range(1, 5):
            request = Request(
                self.endpoint,
                data=payload,
                method="POST",
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/json",
                    "User-Agent": "qnpeps-public-demo/1",
                },
            )
            try:
                with urlopen(request, timeout=self.timeout) as response:
                    body = json.load(response)
                if response.status not in {200, 201} or not body.get("accepted"):
                    raise RuntimeError(
                        f"unexpected dashboard response {response.status}: {body}"
                    )
                return
            except HTTPError as error:
                detail = error.read().decode("utf-8", errors="replace")
                last_error = RuntimeError(
                    f"dashboard returned HTTP {error.code}: {detail}"
                )
                if error.code < 500 and error.code != 429:
                    break
            except (OSError, TimeoutError, URLError, json.JSONDecodeError) as error:
                last_error = error
            if attempt < 4:
                time.sleep(min(2 ** (attempt - 1), 4))
        assert last_error is not None
        raise RuntimeError(
            f"could not deliver sequence {event['sequence']} for "
            f"{self.run_id}: {last_error}"
        ) from last_error


def wait_until(target: float) -> None:
    while True:
        remaining = target - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 1.0))


class EnergySeries:
    """Ornstein-Uhlenbeck fluctuations around a slowly decaying energy.

    The trend is the deterministic optimisation curve. The fluctuation is an
    exactly discretised Ornstein-Uhlenbeck process, so consecutive iterations
    stay correlated over roughly ``ENERGY_RELAXATION_ITERATIONS`` and wander
    instead of jumping independently, and its spread contracts towards
    ``ENERGY_CONVERGED_SPREAD_FRACTION`` as the run converges. The reported
    moving average is a real trailing mean over that series.
    """

    def __init__(self, preset: dict[str, Any], *, rng: random.Random) -> None:
        self.preset = preset
        self.rng = rng
        self.relaxation = math.exp(-1.0 / ENERGY_RELAXATION_ITERATIONS)
        self.spread = preset["energy_gain"] * ENERGY_SPREAD_FRACTION
        self.deviation = rng.gauss(0.0, self.spread)
        self.window: deque[float] = deque(maxlen=ENERGY_AVERAGE_WINDOW)

    def trend(self, progress: float) -> float:
        return self.preset["energy_start"] - self.preset["energy_gain"] * (
            1.0 - math.exp(-ENERGY_DECAY_RATE * progress)
        )

    def advance(self, progress: float) -> tuple[float, float]:
        # The increment keeps the process stationary with standard deviation
        # self.spread, so the contraction below is the only thing that shapes
        # the amplitude over the run.
        increment = self.spread * math.sqrt(1.0 - self.relaxation**2)
        self.deviation = self.deviation * self.relaxation + self.rng.gauss(
            0.0,
            increment,
        )
        contraction = 1.0 - (1.0 - ENERGY_CONVERGED_SPREAD_FRACTION) * progress
        energy = self.trend(progress) + contraction * self.deviation
        self.window.append(energy)
        return energy, sum(self.window) / len(self.window)


def progress_values(
    preset: dict[str, Any],
    *,
    iteration: int,
    total_iterations: int,
    rng: random.Random,
    energy_series: EnergySeries,
) -> dict[str, Any]:
    progress = iteration / total_iterations
    energy, energy_moving_average = energy_series.advance(progress)
    iteration_seconds = preset["iteration_seconds"] * rng.uniform(0.88, 1.15)
    ess_percent = min(
        97.0,
        max(3.0, 68.0 + 22.0 * math.sin(iteration * 0.11) + rng.uniform(-3, 3)),
    )
    gpu_tpp_percent = min(
        42.0,
        max(8.0, 24.0 + 8.0 * math.sin(iteration * 0.07) + rng.uniform(-2, 2)),
    )
    # Allocated device memory does not drift once a run is resident, so this is
    # a fixed fraction of the card rather than a wave.
    memory_total = preset["memory_gib"]
    memory_used = memory_total * preset["memory_fraction"]
    return {
        "iteration_seconds": iteration_seconds,
        "energy": energy,
        "energy_moving_average": energy_moving_average,
        "ess_percent": ess_percent,
        "gpu_tflops": 10.0 * gpu_tpp_percent,
        "gpu_tpp_percent": gpu_tpp_percent,
        "gpu_memory_used_gib": memory_used,
        "gpu_memory_total_gib": memory_total,
        "throughput": 4096.0 / iteration_seconds,
        "throughput_unit": "samples/s",
        "eta_seconds": iteration_seconds * (total_iterations - iteration),
    }


def run_experiment(
    *,
    index: int,
    preset: dict[str, Any],
    endpoint: str,
    token: str,
    session: str,
    start_at: float,
    duration: float,
    interval: float,
    checkpoint_interval: float,
    timeout: float,
) -> str:
    run_id = f"{session}-{index + 1}-{preset['slug']}"
    allocation_id = f"{run_id}-main"
    iterations = max(1, math.ceil(duration / interval))
    rng = random.Random(20260724 + index * 10_003)
    energy_series = EnergySeries(preset, rng=rng)
    sender = EventSender(
        endpoint=endpoint,
        token=token,
        run_id=run_id,
        component="optimizer",
        timeout=timeout,
    )

    wait_until(start_at)
    sender.send(
        "run.started",
        {
            "title": preset["title"],
            "expected_iterations": iterations,
            "core_hour_budget": preset["budget"],
            "metadata": {
                "mode": "public HTTP demo",
                "system": preset["system"],
                "accelerator": preset["accelerator"],
            },
        },
        component="demo",
    )
    sender.send(
        "allocation.started",
        {
            "note": "Synthetic public-Internet demo allocation",
            "nodes": preset["nodes"],
            "gpus_per_node": preset["gpus_per_node"],
            "accelerator": preset["accelerator"],
        },
        component="scheduler",
        allocation_id=allocation_id,
    )
    log(f"[demo] started {run_id}")

    report_interval = max(1, iterations // 10)
    incident_iteration = math.ceil(iterations * 0.43)
    next_iteration = 1
    next_checkpoint = 1
    end_at = start_at + duration
    while next_iteration <= iterations or (
        start_at + next_checkpoint * checkpoint_interval <= end_at
    ):
        progress_at = (
            start_at + (next_iteration - 1) * interval
            if next_iteration <= iterations
            else math.inf
        )
        checkpoint_at = start_at + next_checkpoint * checkpoint_interval
        if checkpoint_at < progress_at and checkpoint_at <= end_at:
            wait_until(checkpoint_at)
            sender.send(
                "checkpoint.saved",
                {"note": "Synthetic checkpoint metadata only"},
                component="checkpoint",
                iteration=max(1, next_iteration - 1),
                allocation_id=allocation_id,
            )
            next_checkpoint += 1
            continue

        iteration = next_iteration
        wait_until(progress_at)
        sender.send(
            "progress.sample",
            progress_values(
                preset,
                iteration=iteration,
                total_iterations=iterations,
                rng=rng,
                energy_series=energy_series,
            ),
            iteration=iteration,
            allocation_id=allocation_id,
        )
        next_iteration += 1
        if checkpoint_at == progress_at and checkpoint_at <= end_at:
            sender.send(
                "checkpoint.saved",
                {"note": "Synthetic checkpoint metadata only"},
                component="checkpoint",
                iteration=iteration,
                allocation_id=allocation_id,
            )
            next_checkpoint += 1
        if iteration == incident_iteration:
            sender.send(
                "incident.recorded",
                {
                    "category": "numerical_error",
                    "count": 2 + index,
                    "note": "Synthetic numerical recovery",
                },
                component="numerics",
                level="warning",
                iteration=iteration,
                allocation_id=allocation_id,
            )
        if iteration == 1 or iteration % report_interval == 0:
            log(f"[demo] {run_id} iteration {iteration}/{iterations}")

    wait_until(end_at)
    sender.send(
        "allocation.finished",
        {
            "outcome": "completed",
            "note": "Synthetic public-Internet demo allocation",
            "core_hours": preset["budget"] * 0.01,
        },
        component="scheduler",
        allocation_id=allocation_id,
    )
    sender.send(
        "run.finished",
        {
            "outcome": "completed",
            "note": "Ten-minute public HTTP demo completed",
        },
    )
    log(f"[demo] completed {run_id}")
    return run_id


def parser() -> argparse.ArgumentParser:
    argument_parser = argparse.ArgumentParser(
        description=(
            "POST three synthetic experiments to the public dashboard for ten minutes."
        )
    )
    argument_parser.add_argument(
        "--url",
        default=os.environ.get("DASHBOARD_URL"),
        help="public https://...trycloudflare.com URL (or DASHBOARD_URL)",
    )
    argument_parser.add_argument(
        "--duration",
        type=float,
        default=DEFAULT_DURATION_SECONDS,
        help="demo duration in seconds (default: 600)",
    )
    argument_parser.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_INTERVAL_SECONDS,
        help="seconds between progress updates from each experiment (default: 5)",
    )
    argument_parser.add_argument(
        "--checkpoint-interval",
        type=float,
        default=DEFAULT_CHECKPOINT_INTERVAL_SECONDS,
        help="seconds between checkpoint updates from each experiment (default: 2)",
    )
    argument_parser.add_argument(
        "--session",
        help="optional portable prefix for the three generated run IDs",
    )
    argument_parser.add_argument(
        "--timeout",
        type=float,
        default=20.0,
        help="HTTP timeout in seconds",
    )
    return argument_parser


def main() -> None:
    argument_parser = parser()
    args = argument_parser.parse_args()
    token = (
        os.environ.get("DASHBOARD_TOKEN")
        or os.environ.get("OBSERVABILITY_INGEST_TOKEN")
    )
    if not args.url:
        argument_parser.error("set DASHBOARD_URL or pass --url")
    parsed_url = urlparse(args.url)
    if parsed_url.scheme != "https" or not parsed_url.netloc:
        argument_parser.error("--url must be a public HTTPS URL")
    if not token:
        argument_parser.error("set DASHBOARD_TOKEN to the copied ingest token")
    if args.duration <= 0:
        argument_parser.error("--duration must be positive")
    if args.interval <= 0:
        argument_parser.error("--interval must be positive")
    if args.checkpoint_interval <= 0:
        argument_parser.error("--checkpoint-interval must be positive")
    if args.timeout <= 0:
        argument_parser.error("--timeout must be positive")

    session = args.session or datetime.now().strftime("pc-demo-%Y%m%d-%H%M%S")
    if (
        len(session) > 48
        or not session
        or not session[0].isalnum()
        or any(character not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"
               for character in session)
    ):
        argument_parser.error("--session must be a short portable identifier")

    endpoint = f"{args.url.rstrip('/')}/api/v1/events"
    start_at = time.monotonic() + 1.0
    log(f"[demo] endpoint {endpoint}")
    log(
        f"[demo] starting three parallel experiments for "
        f"{args.duration:.0f} seconds; progress every {args.interval:g} seconds "
        f"and checkpoints every {args.checkpoint_interval:g} seconds"
    )

    failures: list[str] = []
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [
            executor.submit(
                run_experiment,
                index=index,
                preset=preset,
                endpoint=endpoint,
                token=token,
                session=session,
                start_at=start_at,
                duration=args.duration,
                interval=args.interval,
                checkpoint_interval=args.checkpoint_interval,
                timeout=args.timeout,
            )
            for index, preset in enumerate(PRESETS)
        ]
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as error:
                failures.append(str(error))

    if failures:
        raise SystemExit("[demo] failed\n" + "\n".join(f"  {item}" for item in failures))
    log("[demo] all experiments completed")


if __name__ == "__main__":
    main()
