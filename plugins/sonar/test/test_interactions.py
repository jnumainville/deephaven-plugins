"""Exercise interaction transport, live engine stats and callback ownership."""

import json
import unittest
from unittest.mock import Mock

from deephaven import dtypes as d, empty_table, input_table
from deephaven.execution_context import get_exec_ctx
from deephaven.plot.sonar._register import FigureType

from .test_foundation import rows, sn


class InteractionTest(unittest.TestCase):
    """Cover optional two-table hover/legend features using the real engine."""

    def test_hover_placement(self):
        """Carry validated placement into figure options rather than column mappings."""
        source = empty_table(1).update(["X=1.0", "Y=2.0", "pointer=`x`"])
        figure = sn.line(source, "X", "Y", hover_anchor="pointer", hover_side="left")
        self.assertEqual("pointer", figure.spec["options"]["hover_anchor"])
        self.assertEqual("left", figure.spec["options"]["hover_side"])
        for name in ("hover_anchor", "hover_side"):
            with self.assertRaisesRegex(ValueError, "INVALID_OPTION"):
                sn.line(source, "X", "Y", **{name: "bogus"})

    def test_all_point_crosshair(self):
        """Expose exact trace tracking without treating the mode as a source column."""
        source = empty_table(3).update(["X=ii", "Y=(double)ii", "all=`not a mode`"])
        figure = sn.area(source, "X", "Y", hover="x_unified", crosshair="all")
        self.assertEqual("all", figure.spec["options"]["crosshair"])
        self.assertNotIn("crosshair", figure.spec["layers"][0]["channels"])
        self.assertEqual({"marks", "keys"}, set(figure.tables))
        for value in (1, 0, None, "yes"):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "INVALID_OPTION"),
            ):
                sn.line(source, "X", "Y", crosshair=value)

    def test_link_options(self):
        """Keep page-level links as figure options and reject unimplemented sync."""
        source = empty_table(3).update(["X=ii", "Y=(double)ii", "a=`not a link`"])
        figure = sn.line(source, "X", "Y", link="a")
        self.assertEqual("a", figure.spec["options"]["link"])
        self.assertNotIn("link", figure.spec["layers"][0]["channels"])
        self.assertEqual({"marks", "keys"}, set(figure.tables))
        explicit = figure.update(link=sn.link("a", axes=["x", "y"], hover=False))
        self.assertEqual(["x", "y"], explicit.spec["options"]["link"]["axes"])
        for value in ("", {"name": "a", "axes": []}, {"name": "a", "bogus": 1}):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "INVALID_OPTION"),
            ):
                sn.line(source, "X", "Y", link=value)
        with self.assertRaisesRegex(ValueError, "UNSUPPORTED_OPTION"):
            sn.link("a", selection=True)

    def test_hover_columns_and_live_stats(self):
        """Keep extra strings dictionary encoded and statistics live per original group."""
        source = input_table(
            {
                "Id": d.long,
                "X": d.long,
                "Y": d.double,
                "Sym": d.string,
                "Note": d.string,
            },
            key_cols="Id",
        )
        source.add(
            empty_table(3).update(
                [
                    "Id=ii",
                    "X=ii",
                    "Y=2.0+ii",
                    "Sym=ii < 2 ? `A` : `B`",
                    "Note=`detail`",
                ]
            )
        )
        figure = sn.scatter(
            source,
            "X",
            "Y",
            by="Sym",
            hover_data=["Note"],
            legend_stats=["last", "min", "max", "avg", "sum", "count"],
        )
        self.assertEqual({"marks", "keys"}, set(figure.tables))
        key_rows = rows(figure.tables["keys"])
        a = next(row for row in key_rows if row["Kind"] == 0 and row["B0"] == "A")
        self.assertEqual(
            ("3.0", "2.0", "3.0", "2.5", "5.0", "2"),
            tuple(
                a[f"Stat_{name}"]
                for name in ("last", "min", "max", "avg", "sum", "count")
            ),
        )
        self.assertTrue(
            any(
                row["Axis"] == "@hover:Note" and row["Label"] == "detail"
                for row in key_rows
            )
        )
        source.add(
            empty_table(1).update(
                ["Id=1L", "X=1L", "Y=10.0", "Sym=`A`", "Note=`changed`"]
            )
        )
        a = next(
            row
            for row in rows(figure.tables["keys"])
            if row["Kind"] == 0 and row["B0"] == "A"
        )
        self.assertEqual(("10.0", "12.0"), (a["Stat_last"], a["Stat_sum"]))

    def test_sparse_optional_schema_and_global_updates(self):
        """Unused features add no columns; immutable updates activate engine stats."""
        table = empty_table(3).update(["X=ii", "Y=(double)ii", "Sym=`A`"])
        figure = sn.line(table, "X", "Y", by="Sym")
        self.assertFalse(
            any(name.startswith("Stat_") for name in figure.tables["keys"].definition)
        )
        changed = figure.update(legend_stats=["last"], last_value_labels=True)
        self.assertEqual(
            ["Stat_last"],
            [
                name
                for name in changed.tables["keys"].definition
                if name.startswith("Stat_")
            ],
        )
        self.assertEqual("2.0", rows(changed.tables["keys"])[0]["Stat_last"])
        disabled = changed.update(legend_stats=[], last_value_labels=False)
        self.assertFalse(
            any(name.startswith("Stat_") for name in disabled.tables["keys"].definition)
        )
        restored = sn.from_spec(changed.spec, changed.tables)
        self.assertEqual(rows(changed.tables["keys"]), rows(restored.tables["keys"]))

    def test_callbacks_survive_updates_and_composition(self):
        """Remap layer callbacks, execute in the captured context and acknowledge cancellation."""
        seen = []

        def callback(payload):
            """Record the callback's payload and creator execution context."""
            seen.append((payload, get_exec_ctx().j_exec_ctx))
            return False

        table = empty_table(1).update(["X=ii", "Y=1.0"])
        first = sn.scatter(table, "X", "Y", on_legend_click=callback).update(
            title="Updated"
        )
        second = sn.scatter(table, "X", "Y", on_click=callback)
        figure = first + second
        connection = Mock()
        stream = FigureType().create_client_connection(figure, connection)
        stream.on_data(
            json.dumps(
                {
                    "type": "EVENT",
                    "name": "on_legend_click",
                    "layer": 0,
                    "request": 1,
                    "payload": {"group": {}},
                }
            ).encode(),
            [],
        )
        self.assertEqual(
            {"type": "EVENT_RESULT", "request": 1, "accepted": False},
            json.loads(connection.on_data.call_args.args[0]),
        )
        self.assertEqual({"group": {}}, seen[0][0])
        self.assertEqual(first._handlers[0].context.j_exec_ctx, seen[0][1])
        stream.on_data(
            json.dumps(
                {
                    "type": "EVENT",
                    "name": "on_click",
                    "layer": 1,
                    "request": 0,
                    "payload": {"values": {"x": "0"}},
                }
            ).encode(),
            [],
        )
        self.assertEqual(2, len(seen))
        stream.on_close()
        self.assertEqual(1, second.tables["marks"].size)

    def test_validation(self):
        """Reject invalid implemented options and malformed callback requests explicitly."""
        table = empty_table(1).update(["X=ii", "Y=1.0"])
        for options in (
            {"legend_highlight": "yes"},
            {"legend_search": "yes"},
            {"performance_hud": "yes"},
            {"style_persistent": "yes"},
            {"legend_dim_opacity": -0.1},
            {"legend_dim_opacity": 1.1},
            {"legend_dim_opacity": True},
            {"legend_dim_opacity": float("nan")},
            {"hover": "bad"},
            {"legend_stats": ["bad"]},
            {"hover_data": "Y"},
            {"crosshair": "yes"},
            {"legend": "bad"},
            {"toolbar": "yes"},
            {"context_menu": 1},
            {"max_fps": 0},
            {"max_fps": True},
            {"max_fps": float("inf")},
            {"render_on": "interval:0ms"},
            {"render_on": "interval:2147483648ms"},
        ):
            with (
                self.subTest(options=options),
                self.assertRaisesRegex(ValueError, "INVALID_OPTION"),
            ):
                sn.scatter(table, "X", "Y", **options)
        figure = sn.scatter(table, "X", "Y")
        stream = FigureType().create_client_connection(figure, Mock())
        for name in (None, 42, [], {}, "not_an_event"):
            with (
                self.subTest(name=name),
                self.assertRaisesRegex(ValueError, "INVALID_MESSAGE"),
            ):
                stream.on_data(
                    json.dumps(
                        {"type": "EVENT", "name": name, "layer": 0, "request": 0}
                    ).encode(),
                    [],
                )
        with self.assertRaisesRegex(ValueError, "INVALID_MESSAGE"):
            stream.on_data(
                b'{"type":"EVENT","name":"on_click","layer":99,"request":1}', []
            )

    def test_view_control_options_and_callbacks(self):
        """Forward generated control callbacks and cadence through the real widget stream."""
        source = empty_table(1).update(["X=ii", "Y=1.0"])
        seen = []

        def capture(payload):
            """Record a view-control callback without allocating state tables."""
            seen.append(payload)

        figure = sn.scatter(
            source,
            "X",
            "Y",
            on_select=capture,
            on_deselect=capture,
            on_relayout=capture,
            on_double_click=capture,
            max_fps=10,
            render_on="interval:250ms",
            toolbar=True,
            context_menu=False,
        )
        self.assertEqual({"marks", "keys"}, set(figure.tables))
        self.assertEqual(10, figure.spec["options"]["max_fps"])
        self.assertEqual("interval:250ms", figure.spec["options"]["render_on"])
        stream = FigureType().create_client_connection(figure, Mock())
        for name in ("on_select", "on_deselect", "on_relayout", "on_double_click"):
            stream.on_data(
                json.dumps(
                    {
                        "type": "EVENT",
                        "name": name,
                        "layer": 0,
                        "request": 0,
                        "payload": {"pane": "p0"},
                    }
                ).encode(),
                [],
            )
        self.assertEqual([{"pane": "p0"}] * 4, seen)
        with self.assertRaisesRegex(ValueError, "INVALID_OPTION"):
            figure.update(max_fps=-1)

    def test_legend_highlight_options(self):
        """Persist explicit dimming controls in figure options through immutable updates."""
        table = empty_table(1).update(["X=ii", "Y=1.0"])
        for enabled in (True, False):
            with self.subTest(legend_search=enabled):
                search = sn.line(table, "X", "Y", legend_search=enabled)
                self.assertIs(enabled, search.spec["options"]["legend_search"])
                self.assertIs(
                    not enabled,
                    search.update(legend_search=not enabled).spec["options"][
                        "legend_search"
                    ],
                )
        with self.assertRaisesRegex(ValueError, "INVALID_OPTION"):
            sn.line(table, "X", "Y").update(legend_search="yes")
        figure = sn.line(
            table, "X", "Y", legend_highlight=False, legend_dim_opacity=0.8
        )
        self.assertIs(False, figure.spec["options"]["legend_highlight"])
        self.assertEqual(0.8, figure.spec["options"]["legend_dim_opacity"])
        changed = figure.update(legend_highlight=True, legend_dim_opacity=0)
        persistent = figure.update(style_persistent=True)
        self.assertTrue(persistent.spec["options"]["style_persistent"])
        self.assertFalse(
            persistent.update(style_persistent=False).spec["options"][
                "style_persistent"
            ]
        )
        self.assertTrue(
            sn.line(table, "X", "Y", style_persistent=True).spec["options"][
                "style_persistent"
            ]
        )
        self.assertEqual(0, changed.spec["options"]["legend_dim_opacity"])
        self.assertTrue(
            sn.line(table, "X", "Y", performance_hud=True).spec["options"][
                "performance_hud"
            ]
        )
        self.assertFalse(
            changed.update(performance_hud=False).spec["options"]["performance_hud"]
        )
