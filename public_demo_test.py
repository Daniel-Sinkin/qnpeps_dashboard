#!/usr/bin/env python3
"""Synthetic public demo telemetry regression tests."""

from __future__ import annotations

import math
import random
import statistics
import unittest

import public_demo


SAMPLES = 20_000
SEED = 20260724


def generate(
    index: int = 0,
    *,
    samples: int = SAMPLES,
) -> tuple[public_demo.EnergySeries, list[float], list[float], list[float]]:
    series = public_demo.EnergySeries(
        public_demo.PRESETS[index],
        rng=random.Random(SEED),
    )
    energies: list[float] = []
    averages: list[float] = []
    deviations: list[float] = []
    for iteration in range(1, samples + 1):
        energy, average = series.advance(iteration / samples)
        energies.append(energy)
        averages.append(average)
        deviations.append(series.deviation)
    return series, energies, averages, deviations


def residuals(
    series: public_demo.EnergySeries,
    energies: list[float],
    start: int,
    stop: int,
    samples: int = SAMPLES,
) -> list[float]:
    return [
        energies[index] - series.trend((index + 1) / samples)
        for index in range(start, stop)
    ]


class EnergySeriesTests(unittest.TestCase):
    def test_fluctuation_is_a_stationary_correlated_process(self) -> None:
        series, _energies, _averages, deviations = generate()
        self.assertAlmostEqual(
            statistics.stdev(deviations),
            series.spread,
            delta=0.1 * series.spread,
        )
        self.assertAlmostEqual(
            statistics.correlation(deviations[:-1], deviations[1:]),
            math.exp(-1.0 / public_demo.ENERGY_RELAXATION_ITERATIONS),
            delta=0.01,
        )

    def test_spread_contracts_as_the_run_converges(self) -> None:
        series, energies, _averages, _deviations = generate()
        early = statistics.stdev(residuals(series, energies, 0, 2_000))
        late = statistics.stdev(
            residuals(series, energies, SAMPLES - 2_000, SAMPLES)
        )
        self.assertLess(late, 0.45 * early)
        self.assertGreater(late, 0.1 * early)

    def test_moving_average_is_a_smoother_trailing_mean(self) -> None:
        _series, energies, averages, _deviations = generate()
        window = energies[-public_demo.ENERGY_AVERAGE_WINDOW :]
        self.assertAlmostEqual(averages[-1], statistics.fmean(window), places=12)
        self.assertAlmostEqual(averages[0], energies[0], places=12)

        def roughness(values: list[float]) -> float:
            return statistics.stdev(
                [later - earlier for earlier, later in zip(values, values[1:])]
            )

        self.assertLess(roughness(averages), roughness(energies) / 3.0)

    def test_trend_decays_towards_the_preset_asymptote(self) -> None:
        for index, preset in enumerate(public_demo.PRESETS):
            series, _energies, _averages, _deviations = generate(index)
            trend = [series.trend(step / 200) for step in range(201)]
            for earlier, later in zip(trend, trend[1:]):
                self.assertLess(later, earlier)
            asymptote = preset["energy_start"] - preset["energy_gain"]
            self.assertAlmostEqual(
                trend[-1],
                asymptote,
                delta=0.02 * abs(preset["energy_gain"]),
            )

    def test_progress_values_reports_the_series_and_is_reproducible(self) -> None:
        preset = public_demo.PRESETS[0]
        values = []
        for _repeat in range(2):
            series = public_demo.EnergySeries(preset, rng=random.Random(SEED))
            values.append(
                [
                    public_demo.progress_values(
                        preset,
                        iteration=iteration,
                        total_iterations=64,
                        rng=random.Random(SEED),
                        energy_series=series,
                    )
                    for iteration in range(1, 9)
                ]
            )
        self.assertEqual(values[0], values[1])

        sample = values[0][-1]
        self.assertIn("energy", sample)
        self.assertIn("energy_moving_average", sample)
        self.assertNotEqual(sample["energy"], sample["energy_moving_average"])
        self.assertAlmostEqual(
            sample["energy_moving_average"],
            statistics.fmean(item["energy"] for item in values[0]),
            places=12,
        )


if __name__ == "__main__":
    unittest.main()
