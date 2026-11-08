"""Verify optional engine styling without extra exports or Python listeners."""

import unittest

from deephaven import dtypes as d, empty_table, input_table

from .test_foundation import rows, sn


class StylingTest(unittest.TestCase):
    """Cover live maps, future groups, ordered rules and immutable channel rewiring."""

    def test_formula_and_rewire(self):
        """Resolve expressions server-side and add styling slots immutably."""
        source = empty_table(4).update(
            ["X=ii", "Y=(double)ii", "Sym=ii%2==0?`SPY`:`A`"]
        )
        original = sn.scatter(source, "X", "Y", by="Sym")
        styled = original.update_layers(color="Sym == `SPY` ? `red` : null", size="Y")
        self.assertNotIn("color", original.spec["layers"][0]["channels"])
        self.assertIn("color", styled.spec["layers"][0]["channels"])
        self.assertNotIn("size_label", styled.spec["layers"][0]["channels"])
        self.assertEqual("Y", styled.spec["layers"][0]["options"]["size_label"])
        self.assertEqual({"marks", "keys"}, set(styled.tables))
        labels = [
            r["Label"] for r in rows(styled.tables["keys"]) if r["Axis"] == "@color"
        ]
        self.assertIn("red", labels)

    def test_live_map_and_rules(self):
        """Keep map changes and newly appearing groups on the keys subscription."""
        source = input_table(
            {"Id": d.long, "X": d.long, "Y": d.double, "Sym": d.string}, key_cols="Id"
        )
        source.add(empty_table(1).update(["Id=1L", "X=1L", "Y=2.0", "Sym=`A`"]))
        mapping = input_table({"Sym": d.string, "color": d.string}, key_cols="Sym")
        mapping.add(empty_table(1).update(["Sym=`A`", "color=`red`"]))
        figure = sn.line(source, "X", "Y", by="Sym", color_map=mapping)
        keys = figure.tables["keys"]
        self.assertEqual(["red"], [r["Style_color"] for r in rows(keys)])
        mapping.add(empty_table(1).update(["Sym=`A`", "color=`blue`"]))
        self.assertEqual(["blue"], [r["Style_color"] for r in rows(keys)])
        mapping.add(empty_table(1).update(["Sym=`B`", "color=`green`"]))
        source.add(empty_table(1).update(["Id=2L", "X=2L", "Y=3.0", "Sym=`B`"]))
        self.assertEqual({"blue", "green"}, {r["Style_color"] for r in rows(keys)})
        rules = figure.update_groups("Sym.startsWith(`A`)", color="pink")
        rules = rules.update_groups("Sym == `A`", color="orange", line_width=4)
        self.assertEqual(
            {"orange", "green"},
            {r["Style_color"] for r in rows(rules.tables["keys"])},
        )
        self.assertIs(keys, figure.tables["keys"])

    def test_unused_styling_is_absent(self):
        """Avoid optional dictionary columns and source joins on plain figures."""
        figure = sn.line(empty_table(2).update(["X=ii", "Y=(double)ii"]), "X", "Y")
        self.assertFalse(
            any(c.startswith("Style_") for c in figure.tables["keys"].definition)
        )

    def test_equalized_color_distribution(self):
        """Evaluate duplicate-aware empirical color percentiles in the engine."""
        source = empty_table(4).update(
            ["X=ii", "Y=(double)ii", "C=ii<2 ? 0.0 : (double)ii"]
        )
        figure = sn.scatter(source, "X", "Y", color="C", color_scale="eq_hist")
        layer = figure.spec["layers"][0]
        slot = layer["channels"]["color"]["slot"]
        self.assertEqual(
            [0.25, 0.25, 0.625, 0.875], [r[slot] for r in rows(figure.tables["marks"])]
        )
        self.assertEqual("eq_hist", layer["options"]["color_transform"])

    def test_group_only_channels_reject_varying_rows(self):
        """Do not silently pick the first width when rows in one group disagree."""
        source = empty_table(2).update(["X=ii", "Y=(double)ii", "W=1.0+ii"])
        with self.assertRaises(Exception) as context:
            sn.line(source, "X", "Y", line_width="W").tables
        self.assertIn("INVALID_STYLE", str(context.exception))

    def test_explicit_style_kwargs_and_missing_maps(self):
        """Expose registry kwargs and reject malformed map tables before export."""
        import inspect

        self.assertIn("opacity_range", inspect.signature(sn.scatter).parameters)
        source = empty_table(2).update(["X=ii", "Y=(double)ii", "Sym=`A`"])
        with self.assertRaisesRegex(ValueError, "INVALID_STYLE"):
            sn.line(source, "X", "Y", by="Sym", color_map=source.view("Sym"))

    def test_group_columns_and_dictionary(self):
        """Transport constant group styles once and preserve numeric map output types."""
        source = empty_table(4).update(
            [
                "X=ii",
                "Y=(double)ii",
                "Sym=ii%2==0?`A`:`B`",
                "Shape=Sym",
                "Width=ii%2==0 ? 2 : 4",
            ]
        )
        figure = sn.line(
            source,
            "X",
            "Y",
            by="Sym",
            symbol="Shape",
            symbol_map={"A": "square", "B": "diamond"},
            line_width="Width",
        )
        self.assertNotIn("symbol", figure.spec["layers"][0]["channels"])
        self.assertNotIn("line_width", figure.spec["layers"][0]["channels"])
        keys = rows(figure.tables["keys"])
        self.assertEqual({"square", "diamond"}, {row["Style_symbol"] for row in keys})
        self.assertEqual({2.0, 4.0}, {row["Style_line_width"] for row in keys})
        mapping = empty_table(2).update(["Sym=ii==0?`A`:`B`", "size=(int)(ii+3)"])
        mapped = sn.scatter(source, "X", "Y", by="Sym", size_map=mapping)
        self.assertEqual(
            {3.0, 4.0}, {row["Style_size"] for row in rows(mapped.tables["keys"])}
        )

    def test_literals_css_and_numeric_formulas(self):
        """Distinguish browser literals from engine expressions when restyling."""
        source = empty_table(3).update(["X=ii", "Y=1.0+ii"])
        styled = sn.scatter(source, "X", "Y", color="Y", size="sqrt(Y)")
        literal = styled.update_layers(color="rgba(255, 0, 0, 0.5)", size=4)
        self.assertNotIn("color", literal.spec["layers"][0]["channels"])
        self.assertNotIn("size", literal.spec["layers"][0]["channels"])
        self.assertEqual(
            "rgba(255, 0, 0, 0.5)", literal.spec["layers"][0]["options"]["color"]
        )
        self.assertEqual(3, literal.tables["marks"].size)

    def test_aggregate_styles(self):
        """Preserve raw bin styles and reject ambiguous per-cell styles explicitly."""
        source = empty_table(4).update(
            [
                "X=(double)(ii/2)",
                "Y=(double)ii",
                "Sym=ii%2==0?`A`:`B`",
                "Shade=ii%2==0?`red`:`blue`",
                "Alpha=0.5",
            ]
        )
        figure = sn.histogram(
            source, "X", by="Sym", bins=2, color="Shade", color_map="identity"
        )
        layer = figure.spec["layers"][0]
        self.assertIn("color", layer["channels"])
        self.assertEqual(4, figure.tables["marks"].size)
        cells = sn.heatmap(source, "X", "Sym", color="Y", opacity="Alpha")
        self.assertIn("opacity", cells.spec["layers"][0]["channels"])
        self.assertEqual(4, cells.tables["marks"].size)
        ambiguous = source.update_view("Alpha=(double)ii")
        with self.assertRaises(Exception) as context:
            sn.heatmap(ambiguous, "Sym", "Sym", color="Y", opacity="Alpha").tables
        self.assertIn("INVALID_STYLE", str(context.exception))

    def test_invalid_style_outputs(self):
        """Reject invalid outputs and unsupported group scaling before rendering."""
        source = empty_table(2).update(["X=ii", "Y=(double)ii"])
        for options in (
            {"opacity": 1.2},
            {"size_range": [-1, 4]},
            {"opacity_map": {"A": 2}},
            {"line_width_range": [1, 4]},
            {"size_scale": "log"},
        ):
            with self.subTest(options=options):
                with self.assertRaisesRegex(ValueError, "INVALID_STYLE"):
                    sn.scatter(source, "X", "Y", **options)

    def test_removed_group_styles_release_validation_and_columns(self):
        """Do not retain obsolete group guards or optional transport columns."""
        source = empty_table(2).update(["X=ii", "Y=(double)ii", "W=(double)ii"])
        original = sn.line(source, "X", "Y", line_width="W")
        literal = original.update_layers(line_width=2)
        self.assertEqual(2, literal.tables["marks"].size)
        self.assertFalse(
            any(c.startswith("Style_") for c in literal.tables["keys"].definition)
        )
        with self.assertRaises(Exception) as context:
            original.tables
        self.assertIn("INVALID_STYLE", str(context.exception))
