"""Validate benchmark source shape and ticking with the real embedded engine."""

import argparse
import time
import unittest
from unittest.mock import patch

from benchmark.server import build_figure, parse_args
from .test_foundation import rows


class BenchmarkTest(unittest.TestCase):
    """Keep benchmark workloads faithful to the two-table production contract."""

    def test_static_scatter(self):
        """Build the requested raw row/group counts, not a downsampled substitute."""
        figure = build_figure(
            argparse.Namespace(
                scenario="scatter_1m", rows=200, groups=4, rate=0, max_raw_rows=100_000
            )
        )
        try:
            self.assertEqual(figure.tables["marks"].size, 200)
            self.assertEqual(figure.tables["keys"].size, 4)
            self.assertEqual(figure.spec["layers"][0]["mark"], "scatter")
        finally:
            figure.close()

    def test_rolling_ticks(self):
        """Verify real append/remove ticks retain bounded rows and producer-owned ids."""
        figure = build_figure(
            argparse.Namespace(
                scenario="churn", rows=200, groups=4, rate=1000, max_raw_rows=100_000
            )
        )
        try:
            deadline = time.monotonic() + 3
            records = rows(figure.tables["marks"])
            while (
                max(record["RowIdLo"] for record in records) < 300
                and time.monotonic() < deadline
            ):
                time.sleep(0.05)
                records = rows(figure.tables["marks"])
            self.assertEqual(len(records), 200)
            self.assertGreaterEqual(max(record["RowIdLo"] for record in records), 300)
            self.assertEqual(len({record["GroupId"] for record in records}), 4)
        finally:
            figure.close()

    def test_default_scenarios(self):
        """Keep static scatter static and ticking scenarios at the documented source rate."""
        with patch("sys.argv", ["benchmark", "--scenario", "scatter_1m"]):
            args = parse_args()
            self.assertEqual(args.rate, 0)
            self.assertEqual(args.groups, 1)
        with patch("sys.argv", ["benchmark"]):
            args = parse_args()
            self.assertEqual(args.rate, 10000)
            self.assertEqual(args.groups, 20)
            self.assertEqual(args.max_raw_rows, 100_000)
            self.assertEqual(args.heap, "2g")

    def test_zoom_lod(self):
        """Keep the benchmark source intact and pass its raw budget to the connection."""
        figure = build_figure(
            argparse.Namespace(
                scenario="zoom_lod", rows=200, groups=4, rate=0, max_raw_rows=8
            )
        )
        try:
            self.assertEqual(figure.tables["marks"].size, 200)
            self.assertEqual(figure.spec["layers"][0]["options"]["downsample"], "m4")
            self.assertEqual(figure.spec["layers"][0]["options"]["max_raw_rows"], 8)
        finally:
            figure.close()

    def test_mark_scenarios(self):
        """Build every new benchmark through the actual engine transform path."""
        for scenario, mark in (
            ("styling_tick", "scatter"),
            ("group_style_tick", "scatter"),
            ("ohlc_stream", "candlestick"),
            ("heatmap_tick", "heatmap"),
            ("histogram_tick", "histogram"),
            ("bar_tick", "bar"),
        ):
            with self.subTest(scenario=scenario):
                figure = build_figure(
                    argparse.Namespace(
                        scenario=scenario,
                        rows=200,
                        groups=4,
                        rate=0,
                        max_raw_rows=100_000,
                    )
                )
                try:
                    self.assertEqual(mark, figure.spec["layers"][0]["mark"])
                    self.assertGreater(figure.tables["marks"].size, 0)
                    self.assertEqual({"marks", "keys"}, set(figure.tables))
                finally:
                    figure.close()
