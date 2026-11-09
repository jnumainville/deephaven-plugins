"""Verify exact core calendar projection and the unchanged two-table boundary."""

import json
from pathlib import Path
import unittest

from deephaven import empty_table, input_table, dtypes as d
from deephaven.calendar import add_calendar, remove_calendar
from deephaven.column import datetime_col, double_col
from deephaven.table_factory import new_table

from .test_foundation import sn, rows


def exact(frame, slot):
    """Reassemble signed transport words without losing nanoseconds."""
    return [
        (int(hi) << 32) + (int(lo) & 0xFFFFFFFF)
        for row in frame
        for hi, lo in [(row[slot + "Hi"], row[slot + "Lo"])]
    ]


class CalendarTest(unittest.TestCase):
    """Use a real core schedule with a lunch break, DST and an early close."""

    @classmethod
    def setUpClass(cls):
        """Register a finite core calendar, not a Sonar session implementation."""
        add_calendar(str(Path(__file__).parent / "resources/sonar.calendar"))

    @classmethod
    def tearDownClass(cls):
        """Remove only this test's named calendar."""
        remove_calendar("SONAR_TEST")

    def test_exact_weekend_lunch_and_raw_values(self):
        """Compress closed time but retain exact wall timestamps for interaction."""
        source = empty_table(4).update(
            [
                "Ts=ii == 0 ? parseInstant(`2024-03-08T21:00:00Z`) : "
                "ii == 1 ? parseInstant(`2024-03-11T13:30:00Z`) : "
                "ii == 2 ? parseInstant(`2024-03-11T16:00:00Z`) : "
                "parseInstant(`2024-03-11T17:00:00.000000001Z`)",
                "Y=(double)ii",
            ]
        )
        figure = sn.line(source, "Ts", "Y", calendar="SONAR_TEST", session_shading=True)
        channels = figure.spec["layers"][0]["channels"]
        marks = rows(figure.tables["marks"])
        business = exact(marks, channels["x"]["slot"])
        wall = exact(marks, channels["wall:x"]["slot"])
        self.assertEqual(business[0], business[1])
        self.assertEqual(1, business[3] - business[2])
        self.assertGreater(wall[1] - wall[0], 2 * 86400 * 10**9)
        keys = rows(figure.tables["keys"])
        sessions = [json.loads(row["Label"]) for row in keys if row["Kind"] == 2]
        self.assertEqual(521, len(sessions))
        early = [s for s in sessions if int(s[0]) == 1732890600000000000]
        self.assertEqual(1, len(early))
        self.assertEqual(9_000_000_000_000, int(early[0][1]) - int(early[0][0]))
        restored = sn.from_spec(figure.spec, figure.tables)
        self.assertEqual(figure.spec, restored.spec)
        self.assertEqual({"marks", "keys"}, set(restored.tables))
        external = figure.spec
        raw = external["layers"][0]["channels"]["wall:x"]
        old_slot = raw["slot"]
        raw["slot"] = "I8"
        transport = figure.tables
        transport["marks"] = transport["marks"].update_view(
            [f"I8{word}={old_slot}{word}" for word in ("Hi", "Lo")]
        )
        imported = sn.from_spec(external, transport)
        self.assertEqual("I8", imported.spec["layers"][0]["channels"]["wall:x"]["slot"])
        self.assertEqual(wall, exact(rows(imported.tables["marks"]), "I8"))
        with self.assertRaisesRegex(ValueError, "SOURCE_UNAVAILABLE"):
            restored.update_axes("x", calendar=False, session_shading=False)
        updated = figure.update_axes("x", calendar=False, session_shading=False)
        self.assertNotIn("wall:x", updated.spec["layers"][0]["channels"])
        self.assertEqual(
            wall, exact(rows(updated.tables["marks"]), channels["x"]["slot"])
        )

    def test_ticking_new_sessions_and_time_y(self):
        """Continue across calendar sessions without metadata refresh or new subscriptions."""
        source = input_table({"Ts": d.Instant, "Y": d.double})
        figure = sn.scatter(
            source,
            "Y",
            "Ts",
            y_axis=sn.axis(calendar="SONAR_TEST", follow=True, window="PT1H"),
        )
        tables = figure.tables
        keys_before = rows(tables["keys"])
        sessions_before = [row for row in keys_before if row["Kind"] == 2]
        source.add(
            new_table(
                [
                    datetime_col(
                        "Ts", ["2024-03-08T21:00:00Z", "2024-03-11T13:30:00Z"]
                    ),
                    double_col("Y", [1, 2]),
                ]
            )
        )
        marks = rows(tables["marks"])
        channel = figure.spec["layers"][0]["channels"]["y"]
        self.assertEqual(2, len(marks))
        self.assertEqual(*exact(marks, channel["slot"]))
        keys_after = rows(tables["keys"])
        self.assertEqual(
            sessions_before, [row for row in keys_after if row["Kind"] == 2]
        )

    def test_invalid_calendar_options(self):
        """Reject unknown names and nonabsolute calendar coordinates explicitly."""
        source = empty_table(1).update(["X=1L", "Y=2.0"])
        for value in ("UNKNOWN_CALENDAR", "", 1):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "INVALID_CALENDAR"),
            ):
                sn.line(source, "X", "Y", calendar=value)
        with self.assertRaisesRegex(ValueError, "INVALID_CALENDAR"):
            sn.line(source, "X", "Y", calendar="SONAR_TEST")
        with self.assertRaisesRegex(ValueError, "INVALID_CALENDAR"):
            sn.line(source, "X", "Y", x_axis=sn.axis(session_shading=True))

    def test_endpoints_annotations_and_named_axes(self):
        """Project every endpoint and inherited annotation through its named axis."""
        source = empty_table(2).update(
            [
                "Ts=parseInstant(`2024-03-11T13:30:00Z`).plusSeconds(ii)",
                "End=Ts.plusSeconds(60)",
                "Y=(double)ii",
                "Y2=Y+1",
            ]
        )
        figure = sn.mark(
            source,
            "rect",
            channels={"x": "Ts", "x2": "End", "y": "Y", "y2": "Y2"},
            x_axis="trading",
        ).update_axes("trading", calendar="SONAR_TEST", side="top")
        layer = figure.spec["layers"][0]
        self.assertIn("wall:x2", layer["channels"])
        frame = rows(figure.tables["marks"])
        self.assertEqual(
            [60_000_000_000] * 2,
            [
                b - a
                for a, b in zip(
                    exact(frame, layer["channels"]["x"]["slot"]),
                    exact(frame, layer["channels"]["x2"]["slot"]),
                )
            ],
        )
        line = sn.line(source, "Ts", "Y", calendar="SONAR_TEST")
        overlay = line + sn.annotations(source, kind="vline", x="Ts")
        self.assertTrue(
            all("wall:x" in layer["channels"] for layer in overlay.spec["layers"])
        )
        self.assertEqual(4, len(rows(overlay.tables["marks"])))
