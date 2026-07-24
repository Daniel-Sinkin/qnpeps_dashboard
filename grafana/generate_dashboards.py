#!/usr/bin/env python3
"""Generate the provisioned Grafana dashboards from compact Python definitions."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent
DASHBOARD_DIR = ROOT / "dashboards"
DATASOURCE = {
    "type": "grafana-postgresql-datasource",
    "uid": "observability-postgres",
}
THRESHOLDS = {
    "mode": "absolute",
    "steps": [{"color": "green", "value": None}],
}


def target(sql: str, *, ref_id: str = "A", result_format: str = "table") -> dict:
    return {
        "datasource": DATASOURCE,
        "editorMode": "code",
        "format": result_format,
        "rawQuery": True,
        "rawSql": sql.strip(),
        "refId": ref_id,
    }


def table_panel(
    *,
    panel_id: int,
    title: str,
    sql: str,
    x: int,
    y: int,
    width: int,
    height: int,
    overrides: list[dict[str, Any]] | None = None,
) -> dict:
    return {
        "datasource": DATASOURCE,
        "fieldConfig": {
            "defaults": {
                "custom": {
                    "align": "auto",
                    "cellOptions": {"type": "auto"},
                    "filterable": False,
                    "inspect": False,
                },
                "mappings": [],
                "thresholds": THRESHOLDS,
            },
            "overrides": overrides or [],
        },
        "gridPos": {"h": height, "w": width, "x": x, "y": y},
        "id": panel_id,
        "options": {
            "cellHeight": "sm",
            "footer": {"countRows": False, "fields": "", "reducer": ["sum"], "show": False},
            "showHeader": True,
            "sortBy": [],
        },
        "pluginVersion": "12.4.0",
        "targets": [target(sql)],
        "title": title,
        "type": "table",
    }


def time_series_panel(
    *,
    panel_id: int,
    title: str,
    sql: str,
    x: int,
    y: int,
    width: int,
    height: int,
    overrides: list[dict[str, Any]],
    minimum: float | None = None,
    maximum: float | None = None,
) -> dict:
    defaults: dict[str, Any] = {
        "color": {"mode": "palette-classic"},
        "custom": {
            "axisBorderShow": False,
            "axisCenteredZero": False,
            "axisColorMode": "text",
            "axisLabel": "",
            "axisPlacement": "auto",
            "barAlignment": 0,
            "drawStyle": "line",
            "fillOpacity": 4,
            "gradientMode": "none",
            "hideFrom": {"legend": False, "tooltip": False, "viz": False},
            "insertNulls": False,
            "lineInterpolation": "linear",
            "lineWidth": 2,
            "pointSize": 3,
            "scaleDistribution": {"type": "linear"},
            "showPoints": "never",
            "spanNulls": False,
            "stacking": {"group": "A", "mode": "none"},
            "thresholdsStyle": {"mode": "off"},
        },
        "mappings": [],
        "thresholds": THRESHOLDS,
    }
    if minimum is not None:
        defaults["min"] = minimum
    if maximum is not None:
        defaults["max"] = maximum
    return {
        "datasource": DATASOURCE,
        "fieldConfig": {"defaults": defaults, "overrides": overrides},
        "gridPos": {"h": height, "w": width, "x": x, "y": y},
        "id": panel_id,
        "options": {
            "legend": {
                "calcs": ["lastNotNull", "min", "max"],
                "displayMode": "table",
                "placement": "bottom",
                "showLegend": True,
            },
            "tooltip": {
                "hideZeros": False,
                "mode": "multi",
                "sort": "none",
            },
        },
        "pluginVersion": "12.4.0",
        "targets": [target(sql, result_format="time_series")],
        "title": title,
        "type": "timeseries",
    }


def field_override(name: str, properties: list[tuple[str, Any]]) -> dict:
    return {
        "matcher": {"id": "byName", "options": name},
        "properties": [
            {"id": property_name, "value": value}
            for property_name, value in properties
        ],
    }


def fetch_action(
    *,
    title: str,
    method: str,
    url: str,
    confirmation: str,
) -> dict:
    return {
        "confirmation": confirmation,
        "fetch": {
            "body": "",
            "headers": [],
            "method": method,
            "queryParams": [],
            "url": url,
        },
        "oneClick": True,
        "title": title,
        "type": "fetch",
        "variables": [],
    }


def run_variable() -> dict:
    query = """
SELECT
    title || '  ·  ' || status AS __text,
    run_uuid::text AS __value
FROM observability.current_summary
ORDER BY display_order
""".strip()
    return {
        "current": {},
        "datasource": DATASOURCE,
        "definition": query,
        "hide": 0,
        "includeAll": False,
        "label": "Experiment",
        "multi": False,
        "name": "run",
        "options": [],
        "query": query,
        "refresh": 1,
        "regex": "",
        "skipUrlSync": False,
        "sort": 0,
        "type": "query",
    }


def navigation_links(active_uid: str) -> list[dict[str, Any]]:
    destinations = [
        ("Overview", "run-overview"),
        ("Logs", "run-logs"),
        ("Run description", "run-description"),
        ("Data", "run-data"),
    ]
    return [
        {
            "asDropdown": False,
            "icon": "dashboard",
            "includeVars": True,
            "keepTime": True,
            "tags": [],
            "targetBlank": False,
            "title": title,
            "tooltip": "",
            "type": "link",
            "url": f"../../d/{uid}/{uid}",
        }
        for title, uid in destinations
        if uid != active_uid
    ]


def dashboard(
    *,
    title: str,
    uid: str,
    panels: list[dict[str, Any]],
    variables: list[dict[str, Any]] | None = None,
) -> dict:
    return {
        "annotations": {"list": []},
        "editable": False,
        "fiscalYearStartMonth": 0,
        "graphTooltip": 1,
        "id": None,
        "links": navigation_links(uid),
        "liveNow": True,
        "panels": panels,
        "refresh": "5s",
        "schemaVersion": 41,
        "tags": ["hpc", "observability"],
        "templating": {"list": [run_variable(), *(variables or [])]},
        "time": {"from": "now-30d", "to": "now"},
        "timepicker": {},
        "timezone": "browser",
        "title": title,
        "uid": uid,
        "version": 1,
        "weekStart": "",
    }


ENERGY_SQL = """
WITH samples AS (
    SELECT
        event_time,
        sequence,
        energy,
        energy_moving_average,
        first_value(energy) OVER (ORDER BY sequence) AS first_energy,
        min(energy) OVER (
            ORDER BY sequence
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS running_min
    FROM observability.progress_samples
    WHERE run_uuid = '$run'::uuid
      AND energy IS NOT NULL
      AND $__timeFilter(event_time)
), scaled AS (
    SELECT
        *,
        greatest(abs(first_energy) * 0.002, 0.000000001) AS scale_step
    FROM samples
)
SELECT
    event_time AS "time",
    energy AS "Energy",
    energy_moving_average AS "Moving average",
    floor(running_min / scale_step) * scale_step - scale_step AS "__scale floor"
FROM scaled
ORDER BY sequence
"""

ESS_SQL = """
SELECT
    event_time AS "time",
    ess_percent AS "ESS"
FROM observability.progress_samples
WHERE run_uuid = '$run'::uuid
  AND ess_percent IS NOT NULL
  AND $__timeFilter(event_time)
ORDER BY sequence
"""

SUMMARY_SQL = """
SELECT facts.metric AS "Metric", facts.value AS "Value"
FROM observability.current_summary AS summary
CROSS JOIN LATERAL (
    VALUES
        (1, 'Run', summary.run_id),
        (2, 'Status', summary.status),
        (3, 'Connected', CASE WHEN summary.connected THEN 'yes' ELSE 'no' END),
        (
            4,
            'Progress',
            COALESCE(summary.current_iteration::text, '—')
                || ' / '
                || COALESCE(summary.expected_iterations::text, '—')
        ),
        (5, 'Phase', COALESCE(summary.phase, '—')),
        (
            6,
            'Iteration time',
            COALESCE(round(summary.iteration_seconds::numeric, 3)::text || ' s', '—')
        ),
        (
            7,
            'ESS',
            COALESCE(round(summary.ess_percent::numeric, 2)::text || ' %', '—')
        ),
        (
            8,
            'Core hours',
            COALESCE(round(summary.core_hours_spent::numeric, 2)::text, '0')
                || ' / '
                || COALESCE(round(summary.core_hour_budget::numeric, 2)::text, '—')
        ),
        (
            9,
            'GPU delivery',
            COALESCE(round(summary.gpu_tpp_percent::numeric, 1)::text || ' %', '—')
        ),
        (
            10,
            'GPU memory',
            COALESCE(round(summary.gpu_memory_used_gib::numeric, 2)::text, '—')
                || ' / '
                || COALESCE(round(summary.gpu_memory_total_gib::numeric, 2)::text, '—')
                || ' GiB'
        ),
        (11, 'Checkpoints', COALESCE(summary.checkpoint_count::text, '0')),
        (
            12,
            'Incidents',
            'numerical '
                || COALESCE(summary.numerical_errors::text, '0')
                || '  crash '
                || COALESCE(summary.crashes::text, '0')
                || '  reset '
                || COALESCE(summary.resets::text, '0')
                || '  stall '
                || COALESCE(summary.stalls::text, '0')
        ),
        (
            13,
            'Last update',
            COALESCE(to_char(summary.last_update_at, 'YYYY-MM-DD HH24:MI:SS TZ'), '—')
        )
) AS facts(sort_order, metric, value)
WHERE summary.run_uuid = '$run'::uuid
ORDER BY facts.sort_order
"""


def overview_dashboard() -> dict:
    energy_overrides = [
        field_override(
            "Energy",
            [
                ("color", {"fixedColor": "#F2495C", "mode": "fixed"}),
                ("custom.lineWidth", 2),
            ],
        ),
        field_override(
            "Moving average",
            [
                ("color", {"fixedColor": "#FF9830", "mode": "fixed"}),
                ("custom.lineWidth", 2),
                ("custom.lineStyle", {"dash": [6, 4], "fill": "dash"}),
            ],
        ),
        field_override(
            "__scale floor",
            [
                ("color", {"fixedColor": "transparent", "mode": "fixed"}),
                ("custom.lineWidth", 0),
                ("custom.fillOpacity", 0),
                (
                    "custom.hideFrom",
                    {"legend": True, "tooltip": True, "viz": False},
                ),
            ],
        ),
    ]
    ess_overrides = [
        field_override(
            "ESS",
            [
                ("color", {"fixedColor": "#73BF69", "mode": "fixed"}),
                ("custom.lineWidth", 2),
            ],
        )
    ]
    panels = [
        time_series_panel(
            panel_id=1,
            title="Energy",
            sql=ENERGY_SQL,
            x=0,
            y=0,
            width=16,
            height=11,
            overrides=energy_overrides,
        ),
        time_series_panel(
            panel_id=2,
            title="Effective sample size",
            sql=ESS_SQL,
            x=0,
            y=11,
            width=16,
            height=11,
            overrides=ess_overrides,
            minimum=0,
            maximum=100,
        ),
        table_panel(
            panel_id=3,
            title="Run summary",
            sql=SUMMARY_SQL,
            x=16,
            y=0,
            width=8,
            height=22,
            overrides=[
                field_override("Metric", [("custom.width", 130)]),
                field_override("Value", [("custom.wrapText", True)]),
            ],
        ),
    ]
    return dashboard(title="Run overview", uid="run-overview", panels=panels)


def logs_dashboard() -> dict:
    level = {
        "allValue": "__all__",
        "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
        "hide": 0,
        "includeAll": True,
        "label": "Level",
        "multi": True,
        "name": "level",
        "options": [],
        "query": "trace,debug,info,warning,error,critical",
        "skipUrlSync": False,
        "type": "custom",
    }
    component_query = """
SELECT DISTINCT component AS __text, component AS __value
FROM observability.activity
WHERE run_uuid = '$run'::uuid
ORDER BY component
""".strip()
    component = {
        "allValue": "__all__",
        "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
        "datasource": DATASOURCE,
        "definition": component_query,
        "hide": 0,
        "includeAll": True,
        "label": "Component",
        "multi": True,
        "name": "component",
        "options": [],
        "query": component_query,
        "refresh": 2,
        "regex": "",
        "skipUrlSync": False,
        "sort": 1,
        "type": "query",
    }
    sql = """
SELECT
    event_time AS "Time",
    level AS "Level",
    component AS "Component",
    iteration AS "Iteration",
    source AS "Source",
    message AS "Message"
FROM observability.activity
WHERE run_uuid = '$run'::uuid
  AND ('${level:raw}' = '__all__' OR level IN (${level:sqlstring}))
  AND (
      '${component:raw}' = '__all__'
      OR component IN (${component:sqlstring})
  )
  AND $__timeFilter(event_time)
ORDER BY event_time DESC, sequence DESC
LIMIT 2000
"""
    panel = table_panel(
        panel_id=1,
        title="Events and provider logs",
        sql=sql,
        x=0,
        y=0,
        width=24,
        height=26,
        overrides=[
            field_override("Time", [("unit", "dateTimeAsIso"), ("custom.width", 190)]),
            field_override("Level", [("custom.width", 90)]),
            field_override("Component", [("custom.width", 150)]),
            field_override("Iteration", [("custom.width", 90)]),
            field_override("Source", [("custom.width", 80)]),
            field_override("Message", [("custom.wrapText", True)]),
        ],
    )
    return dashboard(
        title="Run logs",
        uid="run-logs",
        panels=[panel],
        variables=[level, component],
    )


def description_dashboard() -> dict:
    sql = """
SELECT
    section AS "Section",
    field AS "Field",
    COALESCE(value, '—') AS "Value"
FROM observability.run_detail_rows
WHERE run_uuid = '$run'::uuid
ORDER BY section_order, field_order, field
"""
    panel = table_panel(
        panel_id=1,
        title="Registered run, parameters, hardware, and software",
        sql=sql,
        x=0,
        y=0,
        width=24,
        height=26,
        overrides=[
            field_override("Section", [("custom.width", 170)]),
            field_override("Field", [("custom.width", 220)]),
            field_override("Value", [("custom.wrapText", True)]),
        ],
    )
    return dashboard(
        title="Run description",
        uid="run-description",
        panels=[panel],
    )


def data_dashboard() -> dict:
    command_action = fetch_action(
        title="Run command",
        method="POST",
        url=(
            "../../broker/api/v1/control/runs/${run}/commands/"
            '${__data.fields["Command"]}'
        ),
        confirmation="Send this bounded command to the selected experiment?",
    )
    request_action = fetch_action(
        title="Request artifact",
        method="POST",
        url=(
            "../../broker/api/v1/control/runs/${run}/artifacts/"
            '${__data.fields["Artifact ID"]}'
        ),
        confirmation="Request this artifact from the selected experiment?",
    )
    commands = table_panel(
        panel_id=1,
        title="Provider commands",
        sql="""
SELECT *
FROM (
    VALUES
        ('Refresh catalog', 'refresh-catalog'),
        ('Enable recent-sample feed', 'samples-on'),
        ('Disable recent-sample feed', 'samples-off')
) AS commands("Action", "Command")
""",
        x=0,
        y=0,
        width=8,
        height=6,
        overrides=[
            field_override(
                "Action",
                [
                    ("custom.cellOptions", {"type": "actions"}),
                    ("actions", [command_action]),
                ],
            )
        ],
    )
    catalog = table_panel(
        panel_id=2,
        title="Available provider data",
        sql="""
SELECT
    'Request' AS "Request",
    artifact_id AS "Artifact ID",
    kind AS "Kind",
    label AS "Label",
    iteration AS "Iteration",
    pg_size_pretty(size_bytes) AS "Size",
    temporary AS "Temporary",
    expires_at AS "Expires"
FROM observability.catalog_items
WHERE run_uuid = '$run'::uuid
ORDER BY kind, iteration DESC NULLS LAST, artifact_id
""",
        x=8,
        y=0,
        width=16,
        height=11,
        overrides=[
            field_override(
                "Request",
                [
                    ("custom.cellOptions", {"type": "actions"}),
                    ("actions", [request_action]),
                    ("custom.width", 100),
                ],
            )
        ],
    )
    cache = table_panel(
        panel_id=3,
        title="Cached downloads",
        sql="""
SELECT
    'Download' AS "Download",
    cache_id AS "Cache ID",
    artifact_id AS "Artifact ID",
    kind AS "Kind",
    label AS "Label",
    iteration AS "Iteration",
    pg_size_pretty(size_bytes) AS "Size",
    received_at AS "Received"
FROM observability.cached_artifacts
WHERE run_uuid = '$run'::uuid
ORDER BY received_at DESC
""",
        x=0,
        y=11,
        width=12,
        height=10,
        overrides=[
            field_override(
                "Download",
                [
                    (
                        "links",
                        [
                            {
                                "targetBlank": True,
                                "title": "Download",
                                "url": (
                                    "../../broker/api/v2/artifacts/${run}/"
                                    '${__data.fields["Cache ID"]}'
                                ),
                            }
                        ],
                    ),
                    ("custom.cellOptions", {"type": "data-links"}),
                    ("custom.width", 100),
                ],
            )
        ],
    )
    requests = table_panel(
        panel_id=4,
        title="Artifact requests",
        sql="""
SELECT
    request_id AS "Request ID",
    artifact_id AS "Artifact ID",
    status AS "Status",
    updated_at AS "Updated",
    COALESCE(error, '') AS "Error"
FROM observability.artifact_requests
WHERE run_uuid = '$run'::uuid
ORDER BY updated_at DESC
""",
        x=12,
        y=11,
        width=12,
        height=10,
        overrides=[
            field_override("Error", [("custom.wrapText", True)]),
        ],
    )
    return dashboard(
        title="Run data",
        uid="run-data",
        panels=[commands, catalog, cache, requests],
    )


def main() -> None:
    DASHBOARD_DIR.mkdir(parents=True, exist_ok=True)
    dashboards = [
        overview_dashboard(),
        logs_dashboard(),
        description_dashboard(),
        data_dashboard(),
    ]
    for item in dashboards:
        destination = DASHBOARD_DIR / f"{item['uid']}.json"
        destination.write_text(
            json.dumps(item, indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()
