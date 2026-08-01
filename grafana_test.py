#!/usr/bin/env python3
"""Grafana provisioning and dashboard regression tests."""

from __future__ import annotations

import json
from pathlib import Path
import unittest

from grafana.generate_dashboards import (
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
        ]

    def test_generated_dashboards_are_current_and_share_fixed_run_variable(
        self,
    ) -> None:
        expected = self.dashboards()
        self.assertEqual(
            [item["uid"] for item in expected],
            ["run-overview", "run-logs"],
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
            # Refreshing on time range change keeps the run list current under
            # auto refresh, so a reset cannot leave a stale run selected.
            self.assertEqual(run["refresh"], 2)
            uids = [item["uid"] for item in expected]
            # Canonical Grafana routes: the app's own router handles these, and
            # a path it does not know renders its "page not found" instead.
            for link in dashboard["links"]:
                parts = link["url"].split("/")
                self.assertEqual(parts[:2], ["", "d"])
                self.assertEqual(len(parts), 4)
                self.assertEqual(parts[2], parts[3])
                self.assertIn(parts[2], uids)
                self.assertNotEqual(parts[2], dashboard["uid"])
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
        titles = [panel["title"] for panel in dashboard["panels"]]
        energy = dashboard["panels"][0]
        step = dashboard["panels"][1]
        ess = dashboard["panels"][2]
        self.assertEqual(titles[0], "Energy")
        self.assertTrue(titles[1].startswith("Energy step"))
        # The step chart sits directly under the energy chart it differentiates.
        self.assertEqual(step["gridPos"]["x"], energy["gridPos"]["x"])
        self.assertEqual(
            step["gridPos"]["y"],
            energy["gridPos"]["y"] + energy["gridPos"]["h"],
        )
        self.assertIn("lag(energy)", step["targets"][0]["rawSql"])
        self.assertIn("Relative step", step["targets"][0]["rawSql"])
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
