"""Verify Deephaven-native duration normalization and viewport-only axis options."""

import unittest

from deephaven import empty_table

from .test_foundation import sn


class StreamingTest(unittest.TestCase):
    """Keep streaming configuration immutable and independent of table retention."""

    def test_temporal_durations_and_updates(self):
        """Resolve core durations into exact units through constructors and updates."""
        source = empty_table(3).update(
            [
                "Ts=epochNanosToInstant(1700000000000000001L + ii)",
                "Y=(double)ii",
            ]
        )
        figure = sn.line(
            source,
            "Ts",
            "Y",
            x_axis=sn.axis(
                follow=True,
                window="PT2H",
                range_buttons=["PT15M", "PT2H", "all"],
                fit_y_on_window=True,
            ),
        )
        axis = figure.spec["panes"][0]["axes"]["x"]["options"]
        self.assertEqual("7200000000000", axis["window_span"])
        self.assertIs(axis["fit_y_on_window"], True)
        self.assertEqual(["900000000000", "7200000000000", "all"], axis["range_spans"])
        updated = figure.update_axes("x", window="PT1H")
        self.assertEqual(
            "3600000000000",
            updated.spec["panes"][0]["axes"]["x"]["options"]["window_span"],
        )
        self.assertEqual("7200000000000", axis["window_span"])
        self.assertEqual(3, updated.tables["marks"].size)
        self.assertEqual({"marks", "keys"}, set(updated.tables))
        restored = sn.from_spec(updated.spec, updated.tables)
        self.assertEqual(updated.spec, restored.spec)
        daily = source.update("Day=Ts.atZone(java.time.ZoneOffset.UTC).toLocalDate()")
        days = sn.line(daily, "Day", "Y", x_axis=sn.axis(window="P2D"))
        self.assertEqual(
            "2", days.spec["panes"][0]["axes"]["x"]["options"]["window_span"]
        )

    def test_numeric_spans_shared_axes_and_expand(self):
        """Keep numeric units and per-axis configuration through recursive composition."""
        source = empty_table(3).update(["X=(double)ii", "Y=(double)ii"])
        base = sn.line(
            source,
            "X",
            "Y",
            x_axis=sn.axis(
                follow=True,
                window=100,
                range_buttons=[10, 100, "all"],
            ),
        )
        combined = (base / base).update_axes("y", autorange="expand")
        for pane in combined.spec["panes"]:
            self.assertEqual(100, pane["axes"]["x"]["options"]["window_span"])
            self.assertEqual("expand", pane["axes"]["y"]["options"]["autorange"])
        self.assertEqual(6, combined.tables["marks"].size)

    def test_invalid_streaming_options(self):
        """Reject undefined strategies, unsupported scales and malformed spans."""
        source = empty_table(1).update(["X=1.0", "Y=2.0"])
        for options in (
            {"follow": "yes"},
            {"fit_y_on_window": "yes"},
            {"window": 0},
            {"window": -1},
            {"window": True},
            {"window": float("nan")},
            {"window": "bogus"},
            {"window": "PT1H"},
            {"autorange": "progressive"},
            {"range_buttons": []},
            {"range_buttons": [1, 1]},
            {"range_buttons": ["all", -1]},
            {"type": "log", "follow": True},
            {"range": [0, 10], "follow": True},
        ):
            with (
                self.subTest(options=options),
                self.assertRaisesRegex(ValueError, "INVALID_AXIS"),
            ):
                sn.line(source, "X", "Y", x_axis=options)
        temporal = source.update("Ts=epochNanosToInstant(1L)")
        with self.assertRaisesRegex(ValueError, "INVALID_AXIS"):
            sn.line(temporal, "Ts", "Y", x_axis={"window": 100})
        with self.assertRaisesRegex(ValueError, "INVALID_AXIS"):
            sn.axis(window="P100000000D")
