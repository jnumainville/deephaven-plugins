import ast
import json
from pathlib import Path
import unittest
from unittest.mock import patch, Mock

from deephaven import dtypes as d, empty_table, input_table
from deephaven.pandas import to_pandas
from deephaven.table_factory import merge
from deephaven.update_graph import shared_lock
import pandas as pd
import pyarrow as pa
import numpy as np

import deephaven.plot.sonar as sn
from deephaven.plot.sonar._register import FigureType, SonarRegistration
from deephaven.plot.sonar.charts import CHARTS
from deephaven.plot.sonar.tables import table_schema

HERE = Path(__file__).parent


def fixture():
    """Create a small engine table covering all initial chart shortcuts."""
    return empty_table(4).update(
        [
            "X=(long)ii",
            "Y=(double)ii",
            "O=1.0",
            "H=3.0",
            "L=0.0",
            "C=2.0",
            "Sym=ii%2==0 ? `A` : `B`",
        ]
    )


def rows(table):
    """Read consistent records after pending engine updates have propagated."""
    with shared_lock(table):
        return to_pandas(table).to_dict("records")


class FoundationTest(unittest.TestCase):
    def test_shortcut_goldens(self):
        """Compare every generated shortcut with its spec and schema snapshots."""
        source = fixture()
        for kind, chart in CHARTS.items():
            with self.subTest(kind=kind):
                mapping = dict(
                    zip(
                        chart.channels,
                        (
                            ["X", "O", "H", "L", "C"]
                            if len(chart.channels) == 5
                            else ["X", "Y"]
                        ),
                    )
                )
                figure = getattr(sn, kind)(source, **mapping, by="Sym")
                actual = {
                    "spec": figure.spec,
                    "tables": {n: table_schema(t) for n, t in figure.tables.items()},
                }
                expected = json.loads((HERE / "golden" / f"{kind}.json").read_text())
                self.assertEqual(expected, actual)
                self.assertEqual(4, figure.tables["marks"].size)
                self.assertEqual(2, figure.tables["keys"].size)

    def test_table_roundtrip_and_detached_spec(self):
        """Roundtrip transport tables and isolate spec reads from caller mutation."""
        figure = sn.line(fixture(), "X", "Y", "Sym")
        restored = sn.from_spec(figure.spec, figure.tables)
        self.assertEqual(figure.spec, restored.spec)
        for name in figure.tables:
            self.assertEqual(rows(figure.tables[name]), rows(restored.tables[name]))
        value = figure.spec
        value["options"]["title"] = "Detached"
        self.assertNotIn("title", figure.spec["options"])
        value["options"]["title"] = "Assigned"
        figure.spec = value
        self.assertEqual("Assigned", figure.spec["options"]["title"])

    def test_tick_deltas_without_python_listeners(self):
        """Propagate adds, modifies, and removes entirely inside the engine."""
        source = input_table(
            {"Key": d.long, "X": d.long, "Y": d.double, "Sym": d.string}, key_cols="Key"
        )
        source.add(empty_table(2).update(["Key=ii", "X=ii", "Y=(double)ii", "Sym=`A`"]))
        with patch(
            "deephaven.table_listener.listen",
            side_effect=AssertionError("Python listener"),
        ):
            figure = sn.line(source, "X", "Y", "Sym")
            marks, keys = figure.tables["marks"], figure.tables["keys"]
            original_ids = [(r["RowIdHi"], r["RowIdLo"]) for r in rows(marks)]
            self.assertTrue(marks.is_refreshing)
            self.assertTrue(keys.is_refreshing)
            source.add(
                empty_table(3).update(
                    [
                        "Key=ii",
                        "X=ii",
                        "Y=(double)(ii+10)",
                        "Sym=ii==2 ? `B` : `A`",
                    ]
                )
            )
            updated = rows(marks)
            self.assertEqual(3, len(updated))
            self.assertEqual(2, len(rows(keys)))
            self.assertEqual(
                original_ids, [(r["RowIdHi"], r["RowIdLo"]) for r in updated[:2]]
            )
            self.assertEqual([10, 11, 12], [r["F0"] for r in updated])
            source.delete(empty_table(1).update("Key=0L"))
            self.assertEqual(2, len(rows(marks)))
            self.assertIs(marks, figure.tables["marks"])

    def test_sorted_identity_survives_rekeying(self):
        """Keep supplied row identities stable when upstream sorting moves rows."""
        source = input_table({"Key": d.long, "Y": d.double}, key_cols="Key")
        source.add(empty_table(3).update(["Key=ii", "Y=(double)ii"]))
        figure = sn.line(source.sort("Y"), "Key", "Y", row_id="Key")
        marks = figure.tables["marks"]
        before = {r["I0Lo"]: (r["RowIdHi"], r["RowIdLo"]) for r in rows(marks)}
        source.add(empty_table(1).update(["Key=0L", "Y=20.0"]))
        after = {r["I0Lo"]: (r["RowIdHi"], r["RowIdLo"]) for r in rows(marks)}
        self.assertEqual(before, after)

    def test_composition_reuses_sources_and_bounds_exports(self):
        """Bound exports to two tables across panes, layers, and supplied LODs."""
        a = sn.line(fixture(), "X", "Y")
        f = (a + a) / a
        self.assertEqual(2, len(f.spec["panes"]))
        self.assertEqual(3, len(f.spec["layers"]))
        self.assertEqual(1, len({id(s) for s in f._bindings.values()}))
        large = f / f
        self.assertEqual(6, len(large.spec["layers"]))
        three = sn.stack(a + a, a + a, a + a)
        tables = three.tables
        marks = merge([tables["marks"].update_view(f"Lod=(int){n}") for n in range(5)])
        spec = three.spec
        spec["levels"] = [0, 1, 2, 3, 4]
        supplied = sn.from_spec(spec, {"marks": marks, "keys": tables["keys"]})
        self.assertEqual(3, len(supplied.spec["panes"]))
        self.assertEqual({"marks", "keys"}, set(supplied.tables))
        self.assertEqual(5 * 6 * 4, supplied.tables["marks"].size)

    def test_arbitrary_nested_and_overlapping_composition(self):
        """Preserve recursive layouts, broadcasts, and superimposed structures."""
        a = sn.line(fixture(), "X", "Y")
        nested = ((a | a) / (a + a)) / a
        self.assertEqual(4, len(nested.spec["panes"]))
        self.assertEqual(5, len(nested.spec["layers"]))
        broadcast = (a / a) + a
        self.assertEqual([2, 2], [len(p["layers"]) for p in broadcast.spec["panes"]])
        overlap = (a / a) + (a | a)
        self.assertEqual("overlay", overlap.spec["layout"]["kind"])
        self.assertEqual(4, len(overlap.spec["panes"]))

    def test_updates_are_immutable(self):
        """Patch chart descriptors and channels without mutating earlier figures."""
        original = sn.line(fixture(), "X", "Y")
        changed = original.update(title="Prices", x_axis_follow=True)
        changed = (
            changed.update_axes("y", log=True)
            .update_layers(y="C")
            .update_panes(title="Pane")
        )
        self.assertNotIn("title", original.spec["options"])
        self.assertEqual("Y", original.spec["layers"][0]["channels"]["y"]["column"])
        self.assertEqual("C", changed.spec["layers"][0]["channels"]["y"]["column"])
        self.assertTrue(changed.spec["panes"][0]["axes"]["x"]["options"]["follow"])
        self.assertEqual([2.0] * 4, [r["F0"] for r in rows(changed.tables["marks"])])
        self.assertEqual("Pane", changed.spec["panes"][0]["options"]["title"])

    def test_positioned_composition_preserves_rectangles_and_weights(self):
        """Retain child placement and shared-axis display when emitting a new tree."""
        a = sn.line(fixture(), "X", "Y")
        inset = a.update(rect=[0.6, 0.1, 0.3, 0.3], show_x="all")
        composed = sn.stack(a, inset, heights=[3, 1])
        self.assertEqual([3, 1], composed.spec["layout"]["weights"])
        self.assertTrue(composed.spec["layout"]["share_x"])
        self.assertEqual(
            [0.6, 0.1, 0.3, 0.3], composed.spec["panes"][1]["options"]["rect"]
        )
        self.assertEqual("all", composed.spec["panes"][1]["options"]["show_x"])
        self.assertNotIn("rect", a.spec["options"])
        self.assertEqual({"marks", "keys"}, set(composed.tables))
        overlay = a + inset
        self.assertEqual("overlay", overlay.spec["layout"]["kind"])
        self.assertEqual(2, len(overlay.spec["panes"]))
        self.assertEqual(
            [0.6, 0.1, 0.3, 0.3], overlay.spec["panes"][1]["options"]["rect"]
        )
        for rect in ([0, 0, 0, 1], [0.8, 0, 0.5, 1], [0, 0, 1], [True, 0, 1, 1]):
            with self.subTest(rect=rect), self.assertRaises(sn.SonarError):
                a.update(rect=rect)
        with self.assertRaises(sn.SonarError):
            a.update(show_x="sometimes")

    def test_source_converters(self):
        """Normalize supported static and partitioned sources consistently."""
        values = {"X": [1, 2, 3], "Y": [4.0, 5.0, 6.0]}
        sources = [
            values,
            pd.DataFrame(values),
            pa.table(values),
            [{"X": x, "Y": y} for x, y in zip(values["X"], values["Y"])],
        ]
        figures = [sn.line(source, "X", "Y") for source in sources]
        expected = rows(figures[0].tables["marks"])
        for figure in figures[1:]:
            self.assertEqual(expected, rows(figure.tables["marks"]))
            self.assertEqual(figures[0].spec, figure.spec)
        array = np.array([[1.0, 4.0], [2.0, 5.0]])
        self.assertEqual(
            2, sn.line(array, "X", "Y", columns=["X", "Y"]).tables["marks"].size
        )
        partitioned = fixture().partition_by("Sym")
        figure = sn.line(partitioned, "X", "Y")
        self.assertEqual(["Sym"], figure.spec["layers"][0]["by"])
        self.assertEqual(2, figure.tables["keys"].size)

    def test_type_errors_and_schema_validation(self):
        """Reject unknown columns, incompatible axes, and malformed spec graphs."""
        source = fixture()
        with self.assertRaisesRegex(ValueError, "COLUMN_NOT_FOUND"):
            sn.line(source, "Missing", "Y")
        with self.assertRaisesRegex(ValueError, "AXIS_TYPE_MISMATCH"):
            sn.line(source, "X", "Y") + sn.line(source, "Sym", "Y")
        for mutate in [
            lambda s: s.update(version=2),
            lambda s: s.update(surprise=True),
            lambda s: s["layout"].update(pane="absent"),
            lambda s: s["layers"][0].update(id=7),
        ]:
            spec = sn.line(source, "X", "Y").spec
            mutate(spec)
            with self.assertRaisesRegex(ValueError, "INVALID_SPEC"):
                sn.from_spec(spec, {})
        with self.assertRaisesRegex(ValueError, "INVALID_TABLE_SCHEMA"):
            sn.from_spec(
                sn.line(source, "X", "Y").spec, {"marks": source, "keys": source}
            )

    def test_int64_precision_categories_and_mixed_slots(self):
        """Preserve large integers and align heterogeneous transport slot types."""
        source = empty_table(3).update(
            [
                "X=9007199254740993L+ii",
                "Y=ii==0 ? (String)null : (ii==1 ? `null` : ``)",
            ]
        )
        figure = sn.scatter(source, "X", "Y")
        data = rows(figure.tables["marks"])
        recovered = [(r["I0Hi"] << 32) | (r["I0Lo"] & 0xFFFFFFFF) for r in data]
        self.assertEqual([9007199254740993 + i for i in range(3)], recovered)
        categories = [r for r in rows(figure.tables["keys"]) if r["Kind"] == 1]
        self.assertEqual(3, len({r["Id"] for r in categories}))
        composed = figure + sn.scatter(fixture(), "X", "Y", y_axis="other")
        self.assertEqual(
            {"F0", "I0Hi", "I0Lo", "C0"},
            set(composed.tables["marks"].definition)
            - {"Layer", "GroupId", "Lod", "RowIdHi", "RowIdLo"},
        )

    def test_independent_liveness_and_registration(self):
        """Check independent figure ownership and the two-reference serializer."""
        figure = sn.line(fixture(), "X", "Y")
        composed = figure + figure
        restored = sn.from_spec(figure.spec, figure.tables)
        connection = Mock()
        stream = FigureType().create_client_connection(figure, connection)
        raw, references = connection.on_data.call_args.args
        payload = json.loads(raw)
        self.assertEqual({"marks": 0, "keys": 1}, payload["tables"])
        self.assertEqual("FIGURE", payload["type"])
        self.assertEqual(2, len(references))
        self.assertEqual(figure.tables["marks"].size, references[0].size)
        self.assertEqual(figure.tables["keys"].size + 1, references[1].size)
        self.assertEqual(
            set(payload["spec"]["layers"][0]["channels"]),
            set(figure.spec["layers"][0]["channels"])
            | {
                f"lod:{name}"
                for name in ("start", "end", "count", "min", "max", "first", "last")
            },
        )
        connection.on_data.assert_called_once()
        with self.assertRaisesRegex(ValueError, "UNSUPPORTED_MESSAGE"):
            stream.on_data(b"{}", [])
        stream.on_close()
        stream.on_close()
        self.assertEqual(4, figure.tables["marks"].size)
        with self.assertRaisesRegex(ValueError, "CONNECTION_CLOSED"):
            stream.on_data(b"{}", [])
        callback = Mock()
        with (
            patch(
                "deephaven.plot.sonar._register.DheSafeCallbackWrapper",
                return_value=callback,
            ),
            patch("deephaven.plot.sonar._register.create_js_plugin") as create_plugin,
        ):
            SonarRegistration.register_into(callback)
        self.assertEqual(2, callback.register.call_count)
        create_plugin.assert_called_once_with("deephaven.plot.sonar", "_js")
        figure.close()
        figure.close()
        self.assertEqual(8, composed.tables["marks"].size)
        self.assertEqual(4, restored.tables["marks"].size)
        with self.assertRaisesRegex(ValueError, "FIGURE_CLOSED"):
            _ = figure.tables

    def test_handwritten_module_limits(self):
        """Enforce the foundation's handwritten module size budget."""
        package = HERE.parent / "src/deephaven/plot/sonar"
        for path in package.glob("*.py"):
            if path.name != "_charts.py":
                self.assertLessEqual(len(path.read_text().splitlines()), 400, str(path))

    def test_definition_docstrings(self):
        """Require purpose docstrings on every function and dataclass in the foundation."""
        paths = [
            *(HERE.parent / "src").rglob("*.py"),
            *HERE.rglob("*.py"),
            HERE.parents[2] / "tools/gen_charts.py",
        ]
        for path in paths:
            for node in ast.walk(ast.parse(path.read_text())):
                is_dataclass = isinstance(node, ast.ClassDef) and any(
                    isinstance(decorator, ast.Name)
                    and decorator.id == "dataclass"
                    or isinstance(decorator, ast.Call)
                    and isinstance(decorator.func, ast.Name)
                    and decorator.func.id == "dataclass"
                    for decorator in node.decorator_list
                )
                if (
                    isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                    or is_dataclass
                ):
                    with self.subTest(path=path, definition=node.name):
                        self.assertTrue(ast.get_docstring(node))
