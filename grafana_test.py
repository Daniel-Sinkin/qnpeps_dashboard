#!/usr/bin/env python3
"""Grafana provisioning and dashboard regression tests."""

from __future__ import annotations

import json
from pathlib import Path
import unittest

from grafana.generate_dashboards import (
    data_dashboard,
    description_dashboard,
    logs_dashboard,
    overview_dashboard,
)


ROOT = Path(__file__).resolve().parent
GRAFANA_ROOT = ROOT / "grafana"


class GrafanaProvisioningTests(unittest.TestCase):
    def dashboards(self) -> list[dict]:
        return [
            overview_dashboard(),
            logs_dashboard(),
            description_dashboard(),
            data_dashboard(),
        ]

    def test_generated_dashboards_are_current_and_share_fixed_run_variable(
        self,
    ) -> None:
        expected = self.dashboards()
        self.assertEqual(
            [item["uid"] for item in expected],
            ["run-overview", "run-logs", "run-description", "run-data"],
        )
        for dashboard in expected:
            path = GRAFANA_ROOT / "dashboards" / f"{dashboard['uid']}.json"
            self.assertEqual(
                json.loads(path.read_text(encoding="utf-8")),
                dashboard,
            )
            self.assertEqual(dashboard["refresh"], "5s")
            run = dashboard["templating"]["list"][0]
            self.assertEqual(run["name"], "run")
            self.assertIn("ORDER BY display_order", run["query"])
            self.assertFalse(run["multi"])
            for link in dashboard["links"]:
                parts = link["url"].split("/")
                self.assertEqual(parts[:2], ["", "d"])
                self.assertEqual(len(parts), 4)
                self.assertEqual(parts[2], parts[3])
                self.assertFalse(link["keepTime"])
            self.assertLessEqual(
                max(
                    panel["gridPos"]["y"] + panel["gridPos"]["h"]
                    for panel in dashboard["panels"]
                ),
                26,
            )

    def test_overview_uses_semantic_colors_and_buffered_energy_floor(self) -> None:
        dashboard = overview_dashboard()
        energy = dashboard["panels"][0]
        ess = dashboard["panels"][1]
        source = json.dumps(dashboard)
        self.assertIn("#F2495C", source)
        self.assertIn("#FF9830", source)
        self.assertIn("#73BF69", source)
        self.assertNotIn("#111217", source)
        self.assertNotIn("#181b1f", source)
        self.assertNotIn("#22252b", source)
        self.assertIn("scale_step", energy["targets"][0]["rawSql"])
        self.assertIn("__scale floor", energy["targets"][0]["rawSql"])
        self.assertEqual(ess["fieldConfig"]["defaults"]["min"], 0)
        self.assertEqual(ess["fieldConfig"]["defaults"]["max"], 100)

    def test_data_dashboard_actions_are_bounded_broker_calls(self) -> None:
        dashboard = data_dashboard()
        encoded = json.dumps(dashboard)
        self.assertIn(
            "../../broker/api/v1/control/runs/${run}/commands/",
            encoded,
        )
        self.assertIn(
            "../../broker/api/v1/control/runs/${run}/artifacts/",
            encoded,
        )
        self.assertIn("../../broker/api/v2/artifacts/${run}/", encoded)
        self.assertNotIn("shell", encoded.lower())
        self.assertNotIn("cancel", encoded.lower())
        self.assertNotIn("restart", encoded.lower())

    def test_datasource_uses_reader_and_environment_password(self) -> None:
        datasource = (
            GRAFANA_ROOT
            / "provisioning"
            / "datasources"
            / "observability.yaml"
        ).read_text(encoding="utf-8")
        self.assertIn("user: observability_reader", datasource)
        self.assertIn("${OBSERVABILITY_GRAFANA_DB_PASSWORD}", datasource)
        self.assertIn("${OBSERVABILITY_POSTGRES_PORT}", datasource)
        self.assertIn("maxOpenConns: 5", datasource)
        self.assertNotIn("observability_writer", datasource)


if __name__ == "__main__":
    unittest.main()
