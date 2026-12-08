"""Verify filter options, typed conditions, filtered table swaps and view controllers."""

import json
import unittest
from unittest.mock import Mock

from deephaven import empty_table, input_table, dtypes as d
from deephaven.column import double_col, long_col, string_col
from deephaven.table_factory import new_table

from .test_foundation import sn, rows
from deephaven.plot.sonar._register import FigureType
from deephaven.plot.sonar.filtering import FilterColumn, filter_condition


def source():
    """Return a small three-symbol table with string, long and double columns."""
    return empty_table(6).update(
        [
            "X=(long)ii",
            "Y=(double)ii",
            "Sym=ii % 3 == 0 ? `A` : (ii % 3 == 1 ? `B` : `C`)",
        ]
    )


def messages(connection):
    """Return every decoded message and its exports sent over a mock stream."""
    return [
        (json.loads(bytes(call.args[0])), call.args[1])
        for call in connection.on_data.call_args_list
    ]


def connect(obj):
    """Open a client connection for ``obj`` and close it at test cleanup."""
    connection = Mock()
    stream = FigureType().create_client_connection(obj, connection)
    return stream, connection


def send(stream, message):
    """Send one JSON client message over ``stream``."""
    stream.on_data(json.dumps(message).encode(), [])


class FilteringTest(unittest.TestCase):
    """Filters stay engine-side, typed, and swap exactly two exported tables."""

    def test_options_validate_columns(self):
        """``True`` means the ``by`` columns; unknown, overlapping or conflicting columns fail."""
        figure = sn.line(source(), "X", "Y", by="Sym", filter_by=True)
        self.assertEqual(
            [{"name": "Sym", "type": "java.lang.String", "required": False}],
            [column.to_json() for column in figure.filters],
        )
        with self.assertRaisesRegex(ValueError, "COLUMN_NOT_FOUND"):
            sn.line(source(), "X", "Y", filter_by="Missing")
        with self.assertRaisesRegex(ValueError, "INVALID_FILTER"):
            sn.line(source(), "X", "Y", filter_by="Sym", required_filter_by="Sym")
        other = empty_table(2).update(["X=(long)ii", "Y=1.0", "Sym=(long)ii"])
        with self.assertRaisesRegex(ValueError, "INVALID_FILTER"):
            sn.line(source(), "X", "Y", filter_by="Sym") + sn.line(
                other, "X", "Y", filter_by="Sym"
            )

    def test_typed_conditions_resist_injection(self):
        """String values are literal matches and numbers are range-checked."""
        table = source().update("Note=`x`")
        text = FilterColumn("Sym", "java.lang.String", False)
        hostile = filter_condition(text, "A` || true || `")
        self.assertEqual(0, table.where(hostile).size)
        self.assertEqual(2, table.where(filter_condition(text, "A")).size)
        number = FilterColumn("X", "long", False)
        self.assertEqual(1, table.where(filter_condition(number, "4")).size)
        for bad in ("4 || true", "1e3", str(2**63)):
            with self.assertRaisesRegex(ValueError, "INVALID_FILTER"):
                filter_condition(number, bad)

    def test_filter_message_swaps_both_tables(self):
        """A FILTER message rebuilds marks and keys together; repeats are no-ops."""
        figure = sn.line(source(), "X", "Y", by="Sym", filter_by=True)
        stream, connection = connect(figure)
        self.addCleanup(stream.on_close)
        first, exports = messages(connection)[0]
        self.assertEqual("FIGURE", first["type"])
        self.assertEqual([], first["missing"])
        self.assertFalse(first["view"])
        self.assertEqual(6, exports[0].size)
        send(stream, {"type": "FILTER", "filters": {"Sym": "B"}})
        send(stream, {"type": "FILTER", "filters": {"Sym": "B"}})
        tables = [m for m in messages(connection) if m[0]["type"] == "TABLES"]
        self.assertEqual(1, len(tables))
        marks, keys = tables[0][1]
        self.assertEqual(2, marks.size)
        self.assertEqual(["B"], [r["Label"] for r in rows(keys) if r["Kind"] == 0])
        send(stream, {"type": "FILTER", "filters": {"Sym": {"bad": 1}}})
        self.assertEqual("FILTER_ERROR", messages(connection)[-1][0]["type"])
        self.assertEqual(6, figure.tables["marks"].size)

    def test_required_filters_gate_until_set(self):
        """A required filter exports empty tables and reports the missing column."""
        live = input_table({"Sym": d.string, "X": d.long, "Y": d.double}, key_cols="X")
        live.add(
            new_table(
                [
                    string_col("Sym", ["A", "B"]),
                    long_col("X", [0, 1]),
                    double_col("Y", [1, 2]),
                ]
            )
        )
        figure = sn.line(live, "X", "Y", required_filter_by="Sym")
        stream, connection = connect(figure)
        self.addCleanup(stream.on_close)
        first, exports = messages(connection)[0]
        self.assertEqual(["Sym"], first["missing"])
        self.assertEqual(0, exports[0].size)
        send(stream, {"type": "FILTER", "filters": {"Sym": "A"}})
        latest, exports = messages(connection)[-1]
        self.assertEqual({"type": "TABLES", "revision": 1, "missing": []}, latest)
        live.add(
            new_table(
                [string_col("Sym", ["A"]), long_col("X", [2]), double_col("Y", [3])]
            )
        )
        self.assertEqual([0, 2], [r["I0Lo"] for r in rows(exports[0])])

    def test_lod_filters_keep_level_layout(self):
        """Filtered LOD connections keep the advertised levels and serve viewports."""
        table = empty_table(400).update(
            ["X=(long)ii", "Y=(double)ii", "Sym=ii < 300 ? `A` : `B`"]
        )
        figure = sn.line(table, "X", "Y", by="Sym", filter_by=True, max_raw_rows=50)
        stream, connection = connect(figure)
        self.addCleanup(stream.on_close)
        levels = messages(connection)[0][0]["spec"]["layers"][0]["options"]["lod"]
        send(stream, {"type": "FILTER", "filters": {"Sym": "B"}})
        marks, keys = messages(connection)[-1][1]
        self.assertTrue(all(r["Label"] != "A" for r in rows(keys)))
        self.assertLessEqual(marks.size, 100)
        view = {"type": "LOD_VIEW", "request": 1, "layers": [{"layer": 0, "level": 1}]}
        send(stream, view)
        self.assertEqual("LOD_MARKS", messages(connection)[-1][0]["type"])
        self.assertEqual(
            levels, stream._tables.pyramid.spec["layers"][0]["options"]["lod"]
        )

    def test_view_broadcasts_replays_and_overrides(self):
        """View actions reach every client, replay to late ones, and win on filters."""
        changes = []
        controller = sn.view(
            sn.line(source(), "X", "Y", by="Sym", filter_by=True), changes.append
        )
        stream, connection = connect(controller)
        self.addCleanup(stream.on_close)
        self.assertTrue(messages(connection)[0][0]["view"])
        controller.set_range("x", (1, 4))
        controller.search("A")
        late, late_connection = connect(controller)
        self.addCleanup(late.on_close)
        replayed = [m["action"] for m, _ in messages(late_connection)[1:]]
        self.assertEqual(["range", "search"], replayed)
        self.assertEqual(
            {"axis": "x", "range": {"min": "1", "max": "4"}},
            messages(connection)[1][0]["args"],
        )
        send(stream, {"type": "FILTER", "filters": {"Sym": "A"}})
        controller.set_filters({"Sym": "C"})
        marks = messages(connection)[-1][1][0]
        self.assertEqual(2, marks.size)
        send(
            stream,
            {"type": "VIEW_CHANGE", "origin": "user", "revision": 2, "state": {}},
        )
        self.assertEqual("user", changes[0]["origin"])
        with self.assertRaisesRegex(ValueError, "INVALID_FILTER"):
            controller.set_filters({"Missing": 1})
        stream.on_close()
        controller.reset()
        self.assertEqual("reset", messages(late_connection)[-1][0]["action"])


if __name__ == "__main__":
    unittest.main()
