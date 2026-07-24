#!/usr/bin/env python3
"""Import the old JSON Lines journal into an empty PostgreSQL journal."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from persistence import PostgresJournal
from protocol import DashboardStore


def _run_uuid(record: dict[str, Any]) -> str | None:
    run_uuid = record.get("run_uuid")
    if isinstance(run_uuid, str):
        return run_uuid
    message = record.get("message")
    if (
        record.get("record_type") == "registration"
        and isinstance(message, dict)
        and isinstance(message.get("run_uuid"), str)
    ):
        return message["run_uuid"]
    return None


def _records(path: Path) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, start=1):
            if not line.strip():
                continue
            value = json.loads(line)
            if not isinstance(value, dict):
                raise ValueError(f"{path}:{line_number}: record is not an object")
            result.append(value)
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--state-file", required=True, type=Path)
    parser.add_argument("--max-runs", type=int, default=4)
    args = parser.parse_args()

    if not args.state_file.is_file() or args.state_file.stat().st_size == 0:
        print("[database] no JSON Lines state to migrate")
        return

    records = _records(args.state_file)
    with psycopg.connect(args.database_url) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM observability.journal")
            existing = cursor.fetchone()
            if existing is None:
                raise RuntimeError("could not count PostgreSQL journal records")
            if existing[0]:
                print(
                    "[database] PostgreSQL journal is not empty; "
                    "skipping JSON Lines migration"
                )
                return
            cursor.executemany(
                """
                INSERT INTO observability.journal
                    (record_type, run_uuid, payload)
                VALUES (%s, %s, %s)
                """,
                [
                    (
                        record.get("record_type", "event"),
                        _run_uuid(record),
                        Jsonb(record),
                    )
                    for record in records
                ],
            )

    journal = PostgresJournal(args.database_url)
    try:
        store = DashboardStore(journal=journal, max_runs=args.max_runs)
        print(
            f"[database] migrated {len(records)} records "
            f"for {len(store.runs)} run(s)"
        )
    finally:
        journal.close()


if __name__ == "__main__":
    main()
