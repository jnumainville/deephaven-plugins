"""Verify unified live style maps, sparse schemas and automatic style configuration."""

import inspect
import unittest

from deephaven import dtypes as d, empty_table, input_table

from .test_foundation import rows, sn


class GroupStyleTest(unittest.TestCase):
    """Exercise group-only styling against the real refreshing engine."""

    def test_multi_key_live_map(self):
        """Update several styles together, including future groups and null/deleted maps."""
        source = input_table(
            {
                "Id": d.long,
                "X": d.long,
                "Y": d.double,
                "Sym": d.string,
                "Venue": d.int32,
            },
            key_cols="Id",
        )
        source.add(
            empty_table(2).update(
                [
                    "Id=ii",
                    "X=ii",
                    "Y=2.0+ii",
                    "Sym=`A`",
                    "Venue=(int)ii",
                ]
            )
        )
        mapping = input_table(
            {
                "Sym": d.string,
                "Venue": d.int32,
                "color": d.string,
                "size": d.int32,
                "line_width": d.double,
            },
            key_cols=["Sym", "Venue"],
        )
        mapping.add(
            empty_table(1).update(
                [
                    "Sym=`A`",
                    "Venue=0",
                    "color=`red`",
                    "size=4",
                    "line_width=2.0",
                ]
            )
        )
        figure = sn.scatter(source, "X", "Y", by=["Sym", "Venue"], style_map=mapping)
        marks, keys = figure.tables["marks"], figure.tables["keys"]
        before = rows(marks)
        self.assertEqual({"marks", "keys"}, set(figure.tables))
        self.assertEqual(
            {"Style_color", "Style_size", "Style_line_width"},
            {name for name in keys.definition if name.startswith("Style_")},
        )
        mapping.add(
            empty_table(1).update(
                [
                    "Sym=`A`",
                    "Venue=0",
                    "color=`blue`",
                    "size=8",
                    "line_width=5.0",
                ]
            )
        )
        a = next(row for row in rows(keys) if row["B1"] == "0")
        self.assertEqual(
            ("blue", 8.0, 5.0),
            (a["Style_color"], a["Style_size"], a["Style_line_width"]),
        )
        self.assertEqual(before, rows(marks))
        mapping.add(
            empty_table(1).update(
                [
                    "Sym=`B`",
                    "Venue=2",
                    "color=`green`",
                    "size=6",
                    "line_width=3.0",
                ]
            )
        )
        source.add(
            empty_table(1).update(
                [
                    "Id=2L",
                    "X=2L",
                    "Y=4.0",
                    "Sym=`B`",
                    "Venue=2",
                ]
            )
        )
        self.assertIn("green", {row["Style_color"] for row in rows(keys)})
        mapping.add(
            empty_table(1).update(
                [
                    "Sym=`A`",
                    "Venue=0",
                    "color=(String)null",
                    "size=NULL_INT",
                    "line_width=NULL_DOUBLE",
                ]
            )
        )
        a = next(row for row in rows(keys) if row["B1"] == "0")
        self.assertIsNone(a["Style_color"])
        mapping.delete(empty_table(1).update(["Sym=`B`", "Venue=2"]))
        b = next(row for row in rows(keys) if row["B0"] == "B")
        self.assertIsNone(b["Style_color"])
        source.delete(empty_table(1).update("Id=2L"))
        self.assertEqual(2, len(rows(keys)))

    def test_rules_replacement_and_sparse_composition(self):
        """Preserve precedence and release only the immutable figure's removed map."""
        source = empty_table(2).update(["X=ii", "Y=(double)ii", "Sym=`A`"])
        mapping = empty_table(1).update(["Sym=`A`", "color=`red`", "opacity=0.5"])
        figure = sn.line(source, "X", "Y", by="Sym", style_map=mapping)
        ruled = figure.update_groups("Sym == `A`", color="blue")
        self.assertEqual("blue", rows(ruled.tables["keys"])[0]["Style_color"])
        cleared = figure.update_layers(style_map=None)
        self.assertFalse(
            any(name.startswith("Style_") for name in cleared.tables["keys"].definition)
        )
        self.assertEqual("red", rows(figure.tables["keys"])[0]["Style_color"])
        width = sn.line(source, "X", "Y", by="Sym", line_width="Y*0+2")
        combined = figure + width
        self.assertEqual(
            {"Style_color", "Style_opacity", "Style_line_width"},
            {
                name
                for name in combined.tables["keys"].definition
                if name.startswith("Style_")
            },
        )
        restored = sn.from_spec(combined.spec, combined.tables)
        self.assertEqual(combined.spec, restored.spec)
        self.assertEqual(
            rows(combined.tables["keys"].view(["Layer", "Id", "Style_color"])),
            rows(restored.tables["keys"].view(["Layer", "Id", "Style_color"])),
        )

    def test_validation(self):
        """Reject conflicting maps, malformed typed keys and invalid auto channels."""
        source = empty_table(2).update(["X=ii", "Y=(double)ii", "Sym=`A`"])
        color = empty_table(1).update(["Sym=`A`", "color=`red`"])
        for options in (
            {"style_map": color, "color_map": color},
            {"style_map": color.view("color")},
            {"style_map": empty_table(1).update(["Sym=1", "color=`red`"])},
            {"style_map": empty_table(1).update(["Sym=`A`", "size=`bad`"])},
            {"style_map": source.view("Sym").select_distinct()},
            {"by_style": ["not_a_style"]},
            {"by_style": ["color", "color"]},
        ):
            with self.subTest(options=options):
                with self.assertRaisesRegex(ValueError, "INVALID_STYLE"):
                    sn.line(source, "X", "Y", by="Sym", **options)
        duplicate = empty_table(2).update(["Sym=`A`", "color=`red`"])
        with self.assertRaises(Exception) as context:
            sn.line(source, "X", "Y", by="Sym", style_map=duplicate).tables
        self.assertIn("INVALID_STYLE", str(context.exception))

    def test_auto_controls_and_single_map_schema(self):
        """Expose generated kwargs without allocating per-row automatic style columns."""
        source = empty_table(2).update(["X=ii", "Y=(double)ii", "Sym=ii==0?`A`:`B`"])
        self.assertIn("by_style", inspect.signature(sn.line).parameters)
        self.assertIn("style_map", inspect.signature(sn.line).parameters)
        plain = sn.scatter(source, "X", "Y", by="Sym")
        styled = sn.scatter(source, "X", "Y", by="Sym", by_style=["color", "symbol"])
        self.assertEqual(rows(plain.tables["marks"]), rows(styled.tables["marks"]))
        self.assertEqual(
            set(plain.tables["keys"].definition), set(styled.tables["keys"].definition)
        )
        self.assertEqual(
            ["color", "symbol"], styled.spec["layers"][0]["options"]["by_style"]
        )
        disabled = styled.update_layers(by_style=[])
        self.assertEqual([], disabled.spec["layers"][0]["options"]["by_style"])
        mapping = empty_table(1).update(["Sym=`A`", "color=`red`"])
        mapped = plain.update_layers(color_map=mapping)
        self.assertEqual(
            {"Style_color"},
            {
                name
                for name in mapped.tables["keys"].definition
                if name.startswith("Style_")
            },
        )

    def test_legacy_style_schema_and_empty_map(self):
        """Read older full-style specs and handle empty singleton maps without row changes."""
        source = empty_table(2).update(["X=ii", "Y=(double)ii"])
        mapping = input_table({"color": d.string, "size": d.double})
        figure = sn.scatter(source, "X", "Y", style_map=mapping)
        self.assertIsNone(rows(figure.tables["keys"])[0]["Style_color"])
        mapping.add(empty_table(1).update(["color=`blue`", "size=6.0"]))
        self.assertEqual("blue", rows(figure.tables["keys"])[0]["Style_color"])
        legacy = figure.spec
        legacy["layers"][0]["options"].pop("style_key_channels")
        table = figure.tables["keys"].update_view(
            [
                "Style_opacity=Double.NaN",
                "Style_symbol=(String)null",
                "Style_line_width=Double.NaN",
                "Style_line_dash=(String)null",
            ]
        )
        restored = sn.from_spec(
            legacy, {"marks": figure.tables["marks"], "keys": table}
        )
        self.assertEqual("blue", rows(restored.tables["keys"])[0]["Style_color"])
