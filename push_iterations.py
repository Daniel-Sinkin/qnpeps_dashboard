#!/usr/bin/env python3
"""Push synthetic iteration telemetry into a run observatory over HTTP."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import math
import os
from pathlib import Path
import shlex
import time
from urllib.parse import urlparse

import public_demo

ROOT = Path(__file__).resolve().parent
ENV_FILE = ROOT / ".runtime" / "dashboard.env"
LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
DEFAULT_URL = "http://127.0.0.1:8080"
DEFAULT_DURATION_SECONDS = 2 * 60 * 60
DEFAULT_INTERVAL_SECONDS = 5.0


def token_from_env_file(path: Path) -> str | None:
    if not path.is_file():
        return None
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, raw = stripped.partition("=")
        if key.strip() != "OBSERVABILITY_INGEST_TOKEN":
            continue
        values = shlex.split(raw)
        if values:
            return values[0]
    return None


def resolve_token() -> str | None:
    for name in ("DASHBOARD_TOKEN", "OBSERVABILITY_INGEST_TOKEN"):
        value = os.environ.get(name)
        if value:
            return value
    return token_from_env_file(ENV_FILE)


def parser() -> argparse.ArgumentParser:
    argument_parser = argparse.ArgumentParser(
        description=(
            "POST three synthetic experiments to a run observatory. Defaults to "
            "the loopback Caddy endpoint, a two-hour duration, and one "
            "iteration every five seconds per experiment."
        )
    )
    argument_parser.add_argument(
        "--url",
        default=os.environ.get("DASHBOARD_URL", DEFAULT_URL),
        help=f"observatory base URL (or DASHBOARD_URL; default: {DEFAULT_URL})",
    )
    argument_parser.add_argument(
        "--duration",
        type=float,
        default=DEFAULT_DURATION_SECONDS,
        help="run duration in seconds (default: 7200)",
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
        default=public_demo.DEFAULT_CHECKPOINT_INTERVAL_SECONDS,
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

    parsed_url = urlparse(args.url)
    if parsed_url.scheme not in ("http", "https") or not parsed_url.netloc:
        argument_parser.error("--url must be an http or https URL with a host")
    if parsed_url.scheme == "http" and parsed_url.hostname not in LOOPBACK_HOSTS:
        argument_parser.error("plain http is permitted only for loopback hosts")

    token = resolve_token()
    if not token:
        argument_parser.error(
            f"set DASHBOARD_TOKEN, or run setup.sh so {ENV_FILE} exists"
        )

    for name, value in (
        ("--duration", args.duration),
        ("--interval", args.interval),
        ("--checkpoint-interval", args.checkpoint_interval),
        ("--timeout", args.timeout),
    ):
        if value <= 0:
            argument_parser.error(f"{name} must be positive")

    session = args.session or datetime.now().strftime("push-%Y%m%d-%H%M%S")
    if (
        len(session) > 48
        or not session[0].isalnum()
        or any(
            character
            not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"
            for character in session
        )
    ):
        argument_parser.error("--session must be a short portable identifier")

    endpoint = f"{args.url.rstrip('/')}/api/v1/events"
    iterations = max(1, math.ceil(args.duration / args.interval))
    start_at = time.monotonic() + 1.0

    public_demo.log(f"[push] endpoint {endpoint}")
    public_demo.log(f"[push] session {session}")
    public_demo.log(
        f"[push] {len(public_demo.PRESETS)} parallel experiments for "
        f"{args.duration:.0f} seconds; {iterations} iterations each at "
        f"{args.interval:g}-second cadence, checkpoints every "
        f"{args.checkpoint_interval:g} seconds"
    )

    failures: list[str] = []
    with ThreadPoolExecutor(max_workers=len(public_demo.PRESETS)) as executor:
        futures = [
            executor.submit(
                public_demo.run_experiment,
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
            for index, preset in enumerate(public_demo.PRESETS)
        ]
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as error:
                failures.append(str(error))

    if failures:
        raise SystemExit(
            "[push] failed\n" + "\n".join(f"  {item}" for item in failures)
        )
    public_demo.log("[push] all experiments completed")


if __name__ == "__main__":
    main()
