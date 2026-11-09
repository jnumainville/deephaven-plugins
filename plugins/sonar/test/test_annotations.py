"""Verify annotation rows, ticking kind changes and widget event delivery."""

import json
import unittest
from unittest.mock import Mock

from deephaven import dtypes as d, empty_table, input_table
from deephaven.plot.sonar._register import FigureType

from .test_foundation import rows, sn


class AnnotationsTest(unittest.TestCase):
    """Keep annotations on the ordinary marks/keys transport and composition path."""

    def test_literal_annotations_and_broadcast(self):
        """Create all literal kinds, retain labels, and broadcast across a layout."""
        annotations = [
            sn.hline(100),
            sn.vline(2),
            sn.rect(1, 2, 99, 101),
            sn.band(99, 101, opacity=0.2),
            sn.text(2, 100, "entry\nprice", font_size=14),
            sn.marker(2, 100, "diamond"),
        ]
        for figure in annotations:
            with self.subTest(mark=figure.spec["layers"][0]["mark"]):
                self.assertEqual({"marks", "keys"}, set(figure.tables))
                self.assertEqual(1, figure.tables["marks"].size)
                self.assertFalse(figure.spec["layers"][0]["options"]["show_legend"])
        self.assertIn(
            "entry\nprice",
            [row["Label"] for row in rows(annotations[4].tables["keys"])],
        )
        table = empty_table(3).update(["X=(double)ii", "Y=100.0 + ii"])
        base = sn.line(table, "X", "Y")
        combined = (base / base) + annotations[0]
        self.assertEqual(2, len(combined.spec["panes"]))
        self.assertEqual([2, 2], [len(p["layers"]) for p in combined.spec["panes"]])
        self.assertEqual({"marks", "keys"}, set(combined.tables))

    def test_ten_thousand_ticking_mixed_annotations(self):
        """Move rows between kinds and update text without replacing transport handles."""
        source = input_table(
            {
                "Id": d.long,
                "Kind": d.string,
                "X": d.double,
                "Y": d.double,
                "X2": d.double,
                "Y2": d.double,
                "Text": d.string,
            },
            key_cols="Id",
        )
        source.add(
            empty_table(10_000).update(
                [
                    "Id=ii",
                    "Kind=ii % 2 == 0 ? `marker` : `text`",
                    "X=(double)ii",
                    "Y=100.0",
                    "X2=X+1",
                    "Y2=101.0",
                    "Text=`note`",
                ]
            )
        )
        figure = sn.annotations(
            source,
            kind="Kind",
            x="X",
            x2="X2",
            y="Y",
            y2="Y2",
            text="Text",
            row_id="Id",
        )
        marks, keys = figure.tables["marks"], figure.tables["keys"]
        self.assertEqual(10_000, marks.size)
        source.add(
            empty_table(1).update(
                [
                    "Id=0L",
                    "Kind=`band`",
                    "X=0.0",
                    "Y=98.0",
                    "X2=1.0",
                    "Y2=99.0",
                    "Text=`changed`",
                ]
            )
        )
        self.assertIs(marks, figure.tables["marks"])
        self.assertIs(keys, figure.tables["keys"])
        self.assertEqual(10_000, marks.size)
        band_id = next(l["id"] for l in figure.spec["layers"] if l["mark"] == "band")
        self.assertEqual(
            [0], [row["RowIdLo"] for row in rows(marks) if row["Layer"] == band_id]
        )
        source.delete(empty_table(1).update("Id=0L"))
        self.assertEqual(9_999, len(rows(marks)))
        restored = sn.from_spec(figure.spec, figure.tables)
        self.assertEqual(figure.spec, restored.spec)

    def test_annotation_callback_survives_updates_and_composition(self):
        """Dispatch the exact clicked row through the existing widget protocol."""
        callback = Mock()
        figure = sn.hline(100, on_annotation_click=callback).update_layers(color="red")
        figure = sn.marker(2, 100) + figure
        payload = {"row": "9007199254740993", "values": {"y": "100"}}
        stream = FigureType().create_client_connection(figure, Mock())
        stream.on_data(
            json.dumps(
                {
                    "type": "EVENT",
                    "name": "on_annotation_click",
                    "layer": 1,
                    "request": 0,
                    "payload": payload,
                }
            ).encode(),
            [],
        )
        callback.assert_called_once_with(payload)
        stream.on_close()
        self.assertEqual({"marks", "keys"}, set(figure.tables))

    def test_exact_coordinates_nulls_and_live_text(self):
        """Retain int64 endpoints, explicit null labels and dictionary-only text edits."""
        source = input_table(
            {"Id": d.long, "X": d.long, "Y": d.double, "Text": d.string}, key_cols="Id"
        )
        source.add(
            empty_table(2).update(
                [
                    "Id=ii",
                    "X=9007199254740993L + ii",
                    "Y=(double)ii",
                    "Text=ii == 0 ? `first` : (String)null",
                ]
            )
        )
        figure = sn.annotations(
            source, kind="text", x="X", y="Y", text="Text", row_id="Id"
        )
        layer = figure.spec["layers"][0]
        slot = layer["channels"]["x"]["slot"]
        row = rows(figure.tables["marks"])[0]
        self.assertEqual(
            9007199254740993,
            (int(row[slot + "Hi"]) << 32) | (int(row[slot + "Lo"]) & 0xFFFFFFFF),
        )
        source.add(
            empty_table(1).update(
                [
                    "Id=0L",
                    "X=9007199254740993L",
                    "Y=0.0",
                    "Text=`changed`",
                ]
            )
        )
        labels = [
            r["Label"] for r in rows(figure.tables["keys"]) if r["Axis"] == "@text"
        ]
        self.assertIn("changed", labels)
        self.assertNotIn("first", labels)
        self.assertEqual(2, len(rows(figure.tables["marks"])))
        temporal = empty_table(1).update("Ts=epochNanosToInstant(1700000000000000001L)")
        line = sn.annotations(temporal, kind="vline", x="Ts")
        self.assertEqual("time", line.spec["panes"][0]["axes"]["x"]["type"])

    def test_validation(self):
        """Reject unknown kinds, missing mappings, numeric text and invalid font sizes."""
        table = empty_table(1).update(["X=1.0", "Y=2.0"])
        for options in ({"kind": "bogus"}, {"kind": "marker", "x": "X"}):
            with self.assertRaises(ValueError):
                sn.annotations(table, **options)
        for size in (0, -1, True, float("nan")):
            with self.assertRaisesRegex(ValueError, "INVALID_OPTION"):
                sn.text(1, 2, "text", font_size=size)
        with self.assertRaisesRegex(ValueError, "INVALID_ANNOTATION"):
            sn.annotations(table, kind="text", x="X", y="Y", text="Y")
