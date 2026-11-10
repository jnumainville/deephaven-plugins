"""Verify lazy grouped LOD using real engine aggregation and live table changes."""

import json
import unittest
from pathlib import Path
from unittest.mock import Mock

import jpy
from deephaven import empty_table, input_table, dtypes as d
from deephaven.column import long_col, double_col
from deephaven.dherror import DHError
from deephaven.table_factory import new_table

from .test_foundation import sn, rows
from deephaven.plot.sonar.lod_runtime import LodPyramid
from deephaven.plot.sonar.lod_tables import scalar
from deephaven.plot.sonar.spec import from_dict
from deephaven.plot.sonar._register import FigureType


class LodTest(unittest.TestCase):
    """Keep source identity, group extrema and table subscriptions independent of levels."""

    def test_following_coverage_moves_with_annotations(self):
        """Deliver latest samples and labels together without a new viewport request."""
        source = input_table({"X": d.long, "Y": d.double}, key_cols="X")
        source.add(
            new_table(
                [long_col("X", list(range(100))), double_col("Y", list(range(100)))]
            )
        )
        line = sn.line(source, "X", "Y", max_raw_rows=30)
        notes = sn.annotations(
            source.last_by().update("Label=`live`"),
            kind="text",
            x="X",
            y="Y",
            text="Label",
        )
        figure = line + notes
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        for level in (0, 3):
            with self.subTest(level=level):
                table = pyramid.select(
                    [
                        {
                            "layer": 0,
                            "level": level,
                            "range": ["0", "20"],
                            "follow": True,
                        },
                        {"layer": 1, "level": 0},
                    ]
                )
                for end in (200 + level * 100, 250 + level * 100):
                    source.add(
                        new_table([long_col("X", [end]), double_col("Y", [float(end)])])
                    )
                    delivered = rows(table)
                    line_rows = [row for row in delivered if row["Layer"] == 0]
                    labels = [row for row in delivered if row["Layer"] == 1]
                    self.assertTrue(any(row["I0Lo"] == end for row in line_rows))
                    self.assertEqual(end, labels[0]["I0Lo"])
                    self.assertLessEqual(len(line_rows), 30)
        with self.assertRaisesRegex(DHError, "INVALID_LOD_VIEW"):
            pyramid.select(
                [{"layer": 0, "level": 0, "follow": "yes"}, {"layer": 1, "level": 0}]
            )

    def test_following_raw_order_and_budget(self):
        """Sort trailing raw lines and switch growing views to guarded engine detail."""
        source = input_table({"X": d.double, "Y": d.double}, key_cols="X")
        source.add(new_table([double_col("X", [9, 1, 5]), double_col("Y", [9, 1, 5])]))
        figure = sn.line(source, "X", "Y", max_raw_rows=10)
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        table = pyramid.select(
            [{"layer": 0, "level": 0, "range": ["0", "20"], "follow": True}]
        )
        self.assertEqual([1, 5, 9], [row["F0"] for row in rows(table)])
        source.add(
            new_table(
                [
                    double_col("X", list(range(20))),
                    double_col("Y", list(range(20))),
                ]
            )
        )
        self.assertTrue(all(row["Lod"] > 0 for row in rows(table)))
        self.assertTrue(any(row["F0"] == 19 for row in rows(table)))

    def test_grouped_initial_density(self):
        """Bound initial M4 representatives across all groups rather than per group."""
        source = empty_table(20_000).update(
            ["X=(long)ii", "Y=sin(ii * 0.1)", "G=ii % 4"]
        )
        figure = sn.line(source, "X", "Y", by="G", max_raw_rows=100)
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        initial = rows(pyramid.initial())
        self.assertLessEqual(len(initial), 1100)
        self.assertEqual(4, len({row["GroupId"] for row in initial}))
        self.assertTrue(all(row["Lod"] > 0 for row in initial))

    def test_grouped_m4_and_raw_budget(self):
        """Retain first/last/extrema and enforce the raw budget even for skewed data."""
        source = empty_table(200).update(
            ["X=(long)ii", "Y=ii % 10 == 4 ? 100.0 : (double)(ii % 10)", "G=ii % 2"]
        )
        figure = sn.line(source, "X", "Y", by="G", max_raw_rows=10)
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        initial = rows(pyramid.initial())
        self.assertTrue(all(row["Lod"] > 0 for row in initial))
        coarse = rows(pyramid.select([{"layer": 0, "level": 4}]))
        self.assertLess(len(coarse), 200)
        self.assertEqual(100, max(row["F0"] for row in coarse))
        raw = rows(pyramid.select([{"layer": 0, "level": 0, "range": ["20", "25"]}]))
        self.assertEqual(10, len(raw))  # Include each group's two continuity neighbors.
        self.assertTrue(all(row["Lod"] == 0 for row in raw))
        guarded = rows(pyramid.select([{"layer": 0, "level": 0}]))
        self.assertTrue(all(row["Lod"] > 0 for row in guarded))
        self.assertLessEqual(len(pyramid.cache), 4)
        with self.assertRaisesRegex(ValueError, "INVALID_LOD_VIEW"):
            pyramid.select([{"layer": 0, "level": 0, "range": ["x", "25"]}])

    def test_sum_and_live_bounds(self):
        """Update cached sums and whole-source bounds without Python tick listeners."""
        source = input_table({"X": d.long, "Y": d.double}, key_cols="X")
        source.add(
            new_table([long_col("X", [-2, -1, 0, 1]), double_col("Y", [1, 2, 3, 4])])
        )
        figure = sn.bar(source, "X", "Y", downsample="sum", max_raw_rows=2)
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        table = pyramid.select([{"layer": 0, "level": 2}])
        self.assertEqual([3, 7], [r["F0"] for r in rows(table)])
        source.add(new_table([long_col("X", [1, 100000]), double_col("Y", [10, 20])]))
        self.assertEqual([3, 13, 20], [r["F0"] for r in rows(table)])
        metadata = next(r for r in rows(pyramid.keys) if r["Kind"] == 3)
        self.assertEqual(["-2", "100000"], json.loads(metadata["Label"])["x"])
        self.assertEqual(5, json.loads(metadata["Label"])["count"])
        source.delete(new_table([long_col("X", [100000])]))
        self.assertEqual(
            ["-2", "1"],
            json.loads(next(r for r in rows(pyramid.keys) if r["Kind"] == 3)["Label"])[
                "x"
            ],
        )
        identity = next(
            (r["RowIdHi"], r["RowIdLo"]) for r in rows(table) if r["F0"] == 13
        )
        source.delete(new_table([long_col("X", [0])]))
        self.assertEqual(
            identity,
            next((r["RowIdHi"], r["RowIdLo"]) for r in rows(table) if r["F0"] == 10),
        )

    def test_empty_and_disabled(self):
        """Allow initially empty inputs and leave explicitly disabled layers unaggregated."""
        source = input_table({"X": d.long, "Y": d.double})
        figure = sn.line(source, "X", "Y")
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        self.assertEqual(0, pyramid.initial().size)
        source.add(new_table([long_col("X", [1]), double_col("Y", [2])]))
        self.assertEqual(1, pyramid.initial().size)
        disabled = sn.line(source, "X", "Y", downsample=False)
        other = LodPyramid(disabled._spec, disabled.tables)
        self.addCleanup(other.close)
        self.assertEqual({}, other.configs)

    def test_exact_time_and_calendar_metadata(self):
        """Keep nanosecond representatives and bucket metadata exact on both time domains."""
        from deephaven.calendar import add_calendar

        add_calendar(str(Path(__file__).parent / "resources/sonar.calendar"))
        source = empty_table(4).update(
            ["X=parseInstant(`2024-03-08T14:30:00Z`).plusNanos(ii)", "Y=(double)ii"]
        )
        for options in ({}, {"calendar": "SONAR_TEST"}):
            figure = sn.line(source, "X", "Y", **options)
            pyramid = LodPyramid(figure._spec, figure.tables)
            self.addCleanup(pyramid.close)
            layer = from_dict(pyramid.spec).layers[0]
            second = pyramid.configs[0].widths.index(10**9) + 1
            table = pyramid.select([{"layer": 0, "level": second}]).update_view(
                [
                    f"ExactX={scalar(layer.channels['x'])}",
                    f"BucketCount={scalar(layer.channels['lod:count'])}",
                    f"BucketStart={scalar(layer.channels['lod:start'])}",
                    f"BucketEnd={scalar(layer.channels['lod:end'])}",
                ]
            )
            records = rows(table)
            self.assertEqual(2, len(records))
            self.assertEqual(3, records[-1]["ExactX"] - records[0]["ExactX"])
            self.assertTrue(all(r["BucketCount"] == 4 for r in records))
            self.assertTrue(
                all(r["BucketStart"] <= r["ExactX"] < r["BucketEnd"] for r in records)
            )

    def test_subsecond_refinement(self):
        """Refine time buckets below one second before the raw budget is affordable."""
        source = empty_table(1000).update(
            [
                "X=parseInstant(`2024-03-08T14:30:00Z`).plusNanos(ii * 1000000L)",
                "Y=ii % 10 == 4 ? 100.0 : sin(ii * 0.1)",
            ]
        )
        figure = sn.line(source, "X", "Y", max_raw_rows=10)
        self.addCleanup(figure.close)
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        widths = pyramid.configs[0].widths
        self.assertEqual(1, widths[0])
        sizes = []
        for width in (10**9, 100_000_000, 15_000_000, 5_000_000):
            level = widths.index(width) + 1
            table = pyramid.select([{"layer": 0, "level": level}])
            sizes.append(table.size)
            self.assertEqual(100, max(r["F0"] for r in rows(table)))
        self.assertEqual(sorted(set(sizes)), sizes)

    def test_live_raw_budget_and_java_messages(self):
        """Guard ticking raw views in the engine and accept Core's actual byte-array payload."""
        source = input_table({"X": d.long, "Y": d.double}, key_cols="X")
        source.add(new_table([long_col("X", [0, 1]), double_col("Y", [1, 2])]))
        figure = sn.line(source, "X", "Y", max_raw_rows=2)
        connection = Mock()
        stream = FigureType().create_client_connection(figure, connection)
        self.addCleanup(stream.on_close)
        initial = connection.on_data.call_args.args[1][0]
        self.assertTrue(all(r["Lod"] == 0 for r in rows(initial)))
        source.add(new_table([long_col("X", [2, 3]), double_col("Y", [3, 4])]))
        self.assertTrue(all(r["Lod"] > 0 for r in rows(initial)))
        source.delete(new_table([long_col("X", [2, 3])]))
        self.assertTrue(all(r["Lod"] == 0 for r in rows(initial)))
        payload = json.dumps(
            {"type": "LOD_VIEW", "request": 1, "layers": [{"layer": 0, "level": 2}]}
        ).encode()
        stream.on_data(jpy.array("byte", list(payload)), [])
        self.assertEqual(
            "LOD_MARKS", json.loads(connection.on_data.call_args.args[0])["type"]
        )

    def test_invalid_options_and_integer_sums(self):
        """Reject invalid configuration early and preserve integer bar sums without double casts."""
        source = empty_table(4).update(
            ["X=(long)ii", "Y=9007199254740993L", "G=ii % 2"]
        )
        for options in (
            {"downsample": "density"},
            {"max_raw_rows": 0},
            {"max_raw_rows": True},
            {"max_raw_rows": 2**53},
        ):
            with self.assertRaisesRegex(ValueError, "INVALID_DOWNSAMPLE"):
                sn.line(source, "X", "Y", **options)
        figure = sn.bar(source, "X", "Y", by="G", downsample="sum")
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        layer = from_dict(pyramid.spec).layers[0]
        result = pyramid.select([{"layer": 0, "level": 2}]).update_view(
            f"ExactY={scalar(layer.channels['y'])}"
        )
        records = rows(result)
        self.assertEqual([2 * 9007199254740993] * 2, [r["ExactY"] for r in records])
        self.assertEqual(2, len({(r["RowIdHi"], r["RowIdLo"]) for r in records}))

    def test_sharded_bounds_and_log_extrema(self):
        """Merge exact live shard summaries and positive bounds across arbitrary source IDs."""
        source = input_table(
            {"Id": d.long, "X": d.double, "Y": d.double}, key_cols="Id"
        )
        identifiers = [-70000, 0, 70000, 2**63 - 1]
        source.add(
            new_table(
                [
                    long_col("Id", identifiers),
                    double_col("X", [-2, 0, 5, 10]),
                    double_col("Y", [-4, 0, 3, float("nan")]),
                ]
            )
        )
        figure = sn.line(source, "X", "Y", row_id="Id").update_axes("y", log=True)
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        metadata = json.loads(rows(pyramid.summaries[0])[0]["Label"])
        self.assertEqual(4, metadata["count"])
        self.assertEqual(["-2.0", "10.0"], metadata["x"])
        self.assertEqual(["3.0", "3.0"], metadata["positive_y"])
        self.assertNotIn("positive_x", metadata)
        source.delete(new_table([long_col("Id", [70000])]))
        metadata = json.loads(rows(pyramid.summaries[0])[0]["Label"])
        self.assertIsNone(metadata["positive_y"])
        source.delete(new_table([long_col("Id", identifiers)]))
        metadata = json.loads(rows(pyramid.summaries[0])[0]["Label"])
        self.assertEqual(0, metadata["count"])
        self.assertIsNone(metadata["x"])

    def test_tied_extrema_and_gaps(self):
        """Bound tied representatives and preserve one gap without poisoning finite aggregates."""
        source = empty_table(6).update(
            ["X=0L", "Y=ii == 2 ? Double.NaN : (double)(ii % 2)"]
        )
        figure = sn.line(source, "X", "Y")
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        layer = from_dict(pyramid.spec).layers[0]
        result = pyramid.select([{"layer": 0, "level": 1}]).update_view(
            [
                f"Minimum={scalar(layer.channels['lod:min'])}",
                f"Maximum={scalar(layer.channels['lod:max'])}",
                f"Count={scalar(layer.channels['lod:count'])}",
            ]
        )
        records = rows(result)
        self.assertLessEqual(len(records), 5)
        self.assertEqual(
            len(records), len({(r["RowIdHi"], r["RowIdLo"]) for r in records})
        )
        self.assertTrue(all(r["Minimum"] == 0 and r["Maximum"] == 1 for r in records))
        self.assertTrue(all(r["Count"] == 6 for r in records))
        self.assertTrue(any(r["F0"] is None or r["F0"] != r["F0"] for r in records))

    def test_signed_word_boundaries(self):
        """Restore legal NULL_INT word patterns without mistaking them for null long coordinates."""
        values = [-(2**63) + 1, -(2**63) + 2, 2**31, 2**63 - 1]
        source = new_table(
            [
                long_col("X", values),
                double_col("Y", [1, 2, 3, 4]),
            ]
        )
        figure = sn.line(source, "X", "Y", row_id="X")
        self.addCleanup(figure.close)
        pyramid = LodPyramid(figure._spec, figure.tables)
        self.addCleanup(pyramid.close)
        self.assertEqual(values, [r["__lod_x"] for r in rows(pyramid.raw[0])])
        bounds = json.loads(rows(pyramid.summaries[0])[0]["Label"])["x"]
        self.assertEqual([str(values[0]), str(values[-1])], bounds)
        result = pyramid.select(
            [{"layer": 0, "level": 2, "range": [str(values[0]), str(values[1] + 1)]}]
        )
        self.assertEqual(2, result.size)
