"""Exercise mark transforms against real engine tables and ticking updates."""

import unittest

from deephaven import dtypes as d, empty_table, input_table

from .test_foundation import rows, sn


def values(figure, name):
    """Read a channel through its generated transport slot."""
    channel = figure.spec["layers"][0]["channels"][name]
    return [row[channel["slot"]] for row in rows(figure.tables["marks"])]


class MarksTest(unittest.TestCase):
    """Verify PR5 preprocessing without Python listeners or per-group exports."""

    def test_histogram_edges_and_normalization(self):
        """Include the upper bound in the final bin and normalize per group."""
        source = empty_table(5).update(["X=(double)ii", "Sym=`A`"])
        figure = sn.histogram(source, "X", bins=2, range=[0, 4], by="Sym")
        self.assertEqual([0.0, 2.0], values(figure, "x"))
        self.assertEqual([2.0, 4.0], values(figure, "x2"))
        self.assertEqual([2.0, 3.0], values(figure, "y"))
        probability = sn.histogram(
            source, "X", bins=2, range=[0, 4], histnorm="probability"
        )
        self.assertEqual([0.4, 0.6], values(probability, "y"))
        cumulative = sn.histogram(source, "X", bins=2, range=[0, 4], cumulative=True)
        self.assertEqual([2.0, 5.0], values(cumulative, "y"))
        self.assertEqual({"marks", "keys"}, set(figure.tables))

    def test_histogram_ticks_and_empty_range(self):
        """Modify bin counts without rebuilding the figure or exporting new tables."""
        source = input_table({"Id": d.long, "X": d.double}, key_cols="Id")
        source.add(empty_table(2).update(["Id=ii", "X=(double)ii"]))
        figure = sn.histogram(source, "X", bins=2, range=[0, 4])
        marks = figure.tables["marks"]
        self.assertEqual([2.0], values(figure, "y"))
        source.add(empty_table(1).update(["Id=1L", "X=3.0"]))
        self.assertEqual([1.0, 1.0], sorted(values(figure, "y")))
        self.assertIs(marks, figure.tables["marks"])
        source.delete(empty_table(1).update("Id=0L"))
        self.assertEqual([1.0], values(figure, "y"))
        empty = sn.histogram(source.head(0), "X", bins=2, range=[0, 4])
        self.assertEqual(0, empty.tables["marks"].size)

    def test_heatmap_aggregates_cells(self):
        """Aggregate repeated x/y coordinates and keep count-only cells available."""
        source = empty_table(4).update(["X=(double)(ii % 2)", "Y=0.0", "Z=(double)ii"])
        figure = sn.heatmap(source, "X", "Y", color="Z", agg="sum")
        self.assertEqual([2.0, 4.0], values(figure, "color"))
        counts = sn.heatmap(source, "X", "Y")
        self.assertEqual([2.0, 2.0], values(counts, "color"))
        self.assertEqual(2, figure.tables["marks"].size)

    def test_integer_heatmap_average_ticks(self):
        """Retain fractional averages of long values as source cells change."""
        source = input_table(
            {"Id": d.long, "X": d.double, "Y": d.double, "Z": d.long}, key_cols="Id"
        )
        source.add(empty_table(2).update(["Id=ii", "X=0.0", "Y=0.0", "Z=ii"]))
        figure = sn.heatmap(source, "X", "Y", color="Z", agg="avg")
        self.assertEqual([0.5], values(figure, "color"))
        source.add(empty_table(1).update(["Id=1L", "X=0.0", "Y=0.0", "Z=4L"]))
        self.assertEqual([2.0], values(figure, "color"))
        source.delete(empty_table(1).update("Id=0L"))
        self.assertEqual([4.0], values(figure, "color"))

    def test_relative_and_horizontal_bars(self):
        """Generate signed baselines and horizontal endpoints inside the engine."""
        source = empty_table(4).update(["X=`A`", "Y=ii % 2 == 0 ? 2.0 : -3.0"])
        figure = sn.bar(source, "X", "Y", barmode="relative")
        self.assertEqual([2.0, -3.0, 4.0, -6.0], values(figure, "y"))
        self.assertEqual([0.0, 0.0, 2.0, -3.0], values(figure, "y2"))
        horizontal = sn.bar(source, "Y", "X", barmode="relative")
        self.assertEqual([2.0, -3.0, 4.0, -6.0], values(horizontal, "x"))
        self.assertEqual([0.0, 0.0, 2.0, -3.0], values(horizontal, "x2"))
        updated = figure.update_layers(y="Y", barmode="overlay")
        self.assertEqual([2.0, -3.0, 2.0, -3.0], values(updated, "y"))

    def test_invalid_mark_options(self):
        """Reject unsupported shapes, bins, ranges and category-only bars explicitly."""
        source = empty_table(2).update(["X=(double)ii", "Y=1.0", "S=`A`"])
        for options in (
            {"bins": 0},
            {"bins": True},
            {"range": [1, 0]},
            {"histnorm": "bogus"},
        ):
            with (
                self.subTest(options=options),
                self.assertRaisesRegex(ValueError, "INVALID_OPTION"),
            ):
                sn.histogram(source, "X", **options)
        with self.assertRaisesRegex(ValueError, "INVALID_OPTION"):
            sn.line(source, "X", "Y", line_shape="bogus")
        with self.assertRaisesRegex(ValueError, "INVALID_OPTION"):
            sn.bar(source, "S", "S")

    def test_categories_reorder_on_ticks(self):
        """Rank categories by live source totals, not cumulative bar endpoints."""
        source = input_table(
            {"Id": d.long, "X": d.string, "Y": d.double}, key_cols="Id"
        )
        source.add(
            empty_table(2).update(
                ["Id=ii", "X=ii == 0 ? `A` : `B`", "Y=ii == 0 ? 1.0 : 3.0"]
            )
        )
        figure = sn.bar(source, "X", "Y", category_order="value")
        keys = figure.tables["keys"]
        ordered = sorted(
            (r for r in rows(keys) if r["Kind"] == 1), key=lambda r: r["Order"]
        )
        self.assertEqual(["B", "A"], [r["Label"] for r in ordered])
        source.add(empty_table(1).update(["Id=0L", "X=`A`", "Y=5.0"]))
        ordered = sorted(
            (r for r in rows(keys) if r["Kind"] == 1), key=lambda r: r["Order"]
        )
        self.assertEqual(["A", "B"], [r["Label"] for r in ordered])
