#!/usr/bin/env python3
"""PostgreSQL persistence for the observability broker."""

from __future__ import annotations

from copy import deepcopy
from threading import RLock
from typing import Any


class PostgresJournal:
    """Append validated records and publish current run snapshots."""

    backend_name = "postgresql"

    def __init__(self, dsn: str) -> None:
        if not isinstance(dsn, str) or not dsn.strip():
            raise ValueError("PostgreSQL connection string must not be empty")
        try:
            import psycopg
            from psycopg.types.json import Jsonb
        except ImportError as error:
            raise RuntimeError(
                "PostgreSQL persistence requires psycopg from requirements.txt"
            ) from error

        self._psycopg = psycopg
        self._jsonb = Jsonb
        self._lock = RLock()
        self._connection = psycopg.connect(
            dsn,
            autocommit=False,
            application_name="observability-broker",
        )
        self._verify_schema()

    def _verify_schema(self) -> None:
        with self._lock, self._connection.transaction():
            with self._connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT
                        to_regclass('observability.journal'),
                        to_regclass('observability.run_snapshots')
                    """
                )
                journal, snapshots = cursor.fetchone()
        if journal is None or snapshots is None:
            self.close()
            raise RuntimeError(
                "PostgreSQL observability schema is missing; apply sql/schema.sql"
            )

    @staticmethod
    def _record_run_uuid(record: dict[str, Any]) -> str | None:
        run_uuid = record.get("run_uuid")
        if isinstance(run_uuid, str):
            return run_uuid
        if record.get("record_type") == "registration":
            message = record.get("message")
            if isinstance(message, dict) and isinstance(message.get("run_uuid"), str):
                return message["run_uuid"]
        return None

    def append(self, record: dict[str, Any]) -> None:
        record_type = record.get("record_type", "event")
        if not isinstance(record_type, str):
            raise ValueError("journal record_type must be text")
        run_uuid = self._record_run_uuid(record)
        with self._lock, self._connection.transaction():
            with self._connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO observability.journal
                        (record_type, run_uuid, payload)
                    VALUES (%s, %s, %s)
                    """,
                    (record_type, run_uuid, self._jsonb(record)),
                )

    def records(self) -> list[dict[str, Any]]:
        with self._lock, self._connection.transaction():
            with self._connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT payload
                    FROM observability.journal
                    ORDER BY id
                    """
                )
                rows = cursor.fetchall()
        return [deepcopy(row[0]) for row in rows]

    def upsert_snapshot(self, state: dict[str, Any]) -> None:
        connection = state.get("connection", {})
        connected = (
            bool(connection.get("connected"))
            if isinstance(connection, dict)
            else False
        )
        with self._lock, self._connection.transaction():
            with self._connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO observability.run_snapshots (
                        run_uuid,
                        run_id,
                        display_order,
                        revision,
                        title,
                        status,
                        connected,
                        registered_at,
                        last_update_at,
                        state
                    )
                    VALUES (
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s::timestamptz,
                        %s::timestamptz,
                        %s
                    )
                    ON CONFLICT (run_uuid) DO UPDATE SET
                        run_id = EXCLUDED.run_id,
                        display_order = EXCLUDED.display_order,
                        revision = EXCLUDED.revision,
                        title = EXCLUDED.title,
                        status = EXCLUDED.status,
                        connected = EXCLUDED.connected,
                        registered_at = EXCLUDED.registered_at,
                        last_update_at = EXCLUDED.last_update_at,
                        state = EXCLUDED.state,
                        updated_at = now()
                    """,
                    (
                        state["run_uuid"],
                        state["run_id"],
                        state["display_order"],
                        state["revision"],
                        state["title"],
                        state["status"],
                        connected,
                        state.get("registered_at"),
                        state.get("last_update_at"),
                        self._jsonb(state),
                    ),
                )

    def data_start_milliseconds(self) -> int | None:
        """Return when the earliest visible run started, in epoch milliseconds.

        This reads the same view that feeds the dashboards, so a dashboard time
        range derived from it matches what the panels can actually show even
        after the telemetry tables are truncated behind a running broker.
        """
        try:
            with self._lock, self._connection.transaction():
                with self._connection.cursor() as cursor:
                    cursor.execute(
                        """
                        SELECT (extract(epoch FROM min(started_at)) * 1000)::bigint
                        FROM observability.current_summary
                        """
                    )
                    row = cursor.fetchone()
        except self._psycopg.Error:
            return None
        return row[0] if row is not None else None

    def health(self) -> bool:
        try:
            with self._lock, self._connection.transaction():
                with self._connection.cursor() as cursor:
                    cursor.execute("SELECT 1")
                    return cursor.fetchone() == (1,)
        except self._psycopg.Error:
            return False

    def close(self) -> None:
        with self._lock:
            self._connection.close()
