import json
import unittest
from unittest.mock import patch

from deephaven import DHError, empty_table, input_table, dtypes as d
from deephaven.table_factory import new_table
from deephaven.column import string_col, long_col, double_col
from deephaven.plot.sonar import formulas as f

from .test_foundation import fixture, rows, sn, HERE


class ContractTest(unittest.TestCase):
    def test_hash_vectors(self):
        """Keep engine hashes compatible with the shared tuple encoding vectors."""
        vectors = json.loads((HERE / "hash_vectors.json").read_text())
        for vector in vectors:
            with self.subTest(encoded=vector["encoded"]):
                value = vector["value"]
                table = empty_table(1).update(
                    f"S={(f.literal(value) if value is not None else '(String)null')}"
                )
                actual = rows(
                    table.update(
                        [
                            f"Encoded={f.tuple_key((('S', 'java.lang.String'),))}",
                            f"Id={f.hash64('Encoded')}",
                        ]
                    )
                )[0]
                self.assertEqual(vector["encoded"], actual["Encoded"])
                self.assertEqual(vector["id"], actual["Id"])

    def test_formula_builders(self):
        """Check quoting, identifiers, and exact int64 transport expressions."""
        self.assertEqual('"a\\n\\"b"', f.literal('a\n"b'))
        self.assertEqual("Price", f.column("Price"))
        self.assertEqual("\u03b1", f.column("\u03b1"))
        with self.assertRaisesRegex(ValueError, "INVALID_COLUMN_NAME"):
            f.column("x); bad(")
        self.assertEqual(
            [
                "WordHi=java.lang.Long.valueOf(java.lang.Long.rotateRight(Value, 32)).intValue()",
                "WordLo=java.lang.Long.valueOf(Value).intValue()",
            ],
            f.i64_split("Value", "Word"),
        )

    def test_typed_and_unambiguous_tuple_encoding(self):
        """Distinguish nulls, strings, types, and ambiguous tuple boundaries."""
        source = new_table(
            [
                string_col("A", [None, "null", "", "a:b", "a", ""]),
                string_col("B", ["", "", "", "c", "b:c", None]),
                long_col("X", [0, 1, 2, 3, 4, 5]),
            ]
        )
        figure = sn.mark(
            source, "text", channels={"x": "X", "y": "X", "text": "A"}, by=["A", "B"]
        )
        groups = [r for r in rows(figure.tables["keys"]) if r["Kind"] == 0]
        self.assertEqual(6, len(groups))
        self.assertEqual(6, len({r["Id"] for r in groups}))
        numeric = new_table([long_col("X", [1]), string_col("S", ["1"])])
        a = sn.mark(numeric, "point", channels={"x": "X"}, by="X")
        b = sn.mark(numeric, "point", channels={"x": "X"}, by="S")
        self.assertNotEqual(
            rows(a.tables["keys"])[0]["Id"], rows(b.tables["keys"])[0]["Id"]
        )

    def test_hash_collision_fails_but_repeated_tuple_does_not(self):
        """Reject real hash collisions without rejecting repeated group values."""
        repeated = sn.line(fixture(), "X", "Y", "Sym")
        self.assertEqual(2, repeated.tables["keys"].size)
        with patch.object(f, "hash64", return_value="1L"):
            figure = sn.line(fixture(), "X", "Y", "Sym")
            with self.assertRaisesRegex(DHError, "GROUP_HASH_COLLISION"):
                _ = figure.tables

    def test_row_id_validation(self):
        """Reject supplied identities that are duplicated, null, or not long."""
        for values in ([1, 1], [1, None]):
            with self.subTest(values=values):
                source = new_table([long_col("Id", values), double_col("Y", [1, 2])])
                with self.assertRaisesRegex(ValueError, "INVALID_ROW_ID"):
                    sn.line(source, "Id", "Y", row_id="Id")
        with self.assertRaisesRegex(ValueError, "INVALID_ROW_ID"):
            sn.line(fixture(), "X", "Y", row_id="Y")

    def test_raw_words_nulls_and_negative_values(self):
        """Recover every int64 bit across negative values and nullable int words."""
        values = [
            -(2**63) + 1,
            -(2**53) - 1,
            -(2**31),
            -1,
            0,
            2**31,
            2**53 + 1,
            2**63 - 1,
        ]
        table = new_table([long_col("X", values)])
        figure = sn.mark(table, "point", x="X")
        data = rows(figure.tables["marks"])

        # DH's nullable int payload reserves 0x80000000. Restore the raw word.
        def word(value):
            """Restore the raw int32 sentinel from Deephaven's nullable payload."""
            return -(2**31) if value is None else int(value)

        recovered = [
            (word(r["I0Hi"]) << 32) | (word(r["I0Lo"]) & 0xFFFFFFFF) for r in data
        ]
        self.assertEqual(values, recovered)

    def test_time_on_either_axis(self):
        """Preserve temporal precision and units on arbitrary positional channels."""
        source = empty_table(1).update(
            [
                "T=parseInstant(`2024-01-02T03:04:05.123456789Z`)",
                "D=java.time.LocalDate.parse(`1000-01-01`)",
                "L=java.time.LocalTime.parse(`03:04:05.123456789`)",
                "Y=1.5",
            ]
        )
        figure = sn.scatter(source, "Y", "T")
        self.assertEqual("time", figure.spec["panes"][0]["axes"]["y"]["type"])
        data = rows(figure.tables["marks"])[0]
        timestamp = (data["I0Hi"] << 32) | (data["I0Lo"] & 0xFFFFFFFF)
        self.assertEqual(1704164645123456789, timestamp)
        local = sn.mark(source, "point", x="D", y="L")
        data = rows(local.tables["marks"])[0]
        day = (data["I0Hi"] << 32) | (data["I0Lo"] & 0xFFFFFFFF)
        nanos = (data["I1Hi"] << 32) | (data["I1Lo"] & 0xFFFFFFFF)
        self.assertEqual(-354285, day)
        self.assertEqual(11045123456789, nanos)

    def test_named_axes_with_axis_values(self):
        """Support explicit named axes and channels without fixed-count caps."""
        source = fixture()
        figure = (
            sn.line(source, "X", "Y", y_axis="price")
            + sn.bar(source, "X", "C", y_axis="volume")
        ).update(
            axes={
                "price": sn.axis(side="left", title="Price"),
                "volume": sn.axis(side="right", title="Volume"),
            }
        )
        self.assertEqual("right", figure.spec["panes"][0]["axes"]["volume"]["side"])
        # No fixed axis/channel cap.
        axes = {f"a{i}": sn.axis(side="right") for i in range(40)}
        large = figure.update(axes=axes)
        self.assertGreaterEqual(len(large.spec["panes"][0]["axes"]), 40)
        channels = {f"custom{i}": "Y" for i in range(40)}
        generic = sn.mark(source, "custom", channels=channels)
        self.assertEqual(45, len(generic.tables["marks"].definition))
        shortcut = sn.line(
            source, "X", "Y", y_axis="volume", axes={"volume": axes["a0"]}
        )
        self.assertEqual("right", shortcut.spec["panes"][0]["axes"]["volume"]["side"])

    def test_reserved_names_heterogeneous_groups_and_nulls(self):
        """Isolate source names and group types across composed layers."""
        first = new_table(
            [string_col("Layer", ["A", None]), double_col("Y", [1, None])]
        )
        second = new_table([long_col("Layer", [1, 2]), double_col("Y", [3, 4])])
        figure = sn.line(first, "Layer", "Y", by="Layer") + sn.line(
            second, "Layer", "Y", by="Layer", x_axis="numeric"
        )
        self.assertEqual(4, figure.tables["marks"].size)
        groups = [r for r in rows(figure.tables["keys"]) if r["Kind"] == 0]
        self.assertEqual(4, len(groups))
        self.assertEqual(4, len({r["Id"] for r in groups}))

    def test_empty_and_unsupported_sources(self):
        """Handle empty inputs explicitly and reject unsupported scalar types."""
        empty = fixture().head(0)
        figure = sn.line(empty, "X", "Y")
        self.assertEqual(0, figure.tables["marks"].size)
        self.assertEqual(0, figure.tables["keys"].size)
        with self.assertRaisesRegex(ValueError, "HISTOGRAM_RANGE_EMPTY"):
            sn.histogram(empty, "X")
        self.assertEqual(
            0, sn.histogram(empty, "X", range=[0, 10]).tables["marks"].size
        )
        with self.assertRaisesRegex(ValueError, "UNSUPPORTED_COLUMN_TYPE"):
            sn.line(fixture().group_by("Sym"), "Sym", "Y")
        with self.assertRaisesRegex(ValueError, "INVALID_AXIS"):
            sn.axis(type="not-an-axis")

    def test_invalid_slot_aliasing_and_levels(self):
        """Reject malformed slot aliases, grouping metadata, and LOD declarations."""
        for mutate in [
            lambda s: s["layers"][0]["channels"]["x"].update(slot="RowIdHi"),
            lambda s: s["layers"][0]["channels"]["y"].update(slot="I0"),
            lambda s: s.update(levels=[0, -1]),
            lambda s: s.update(levels=[0, 0]),
            lambda s: s["layers"][0].update(by_types=["long"]),
        ]:
            value = sn.line(fixture(), "X", "Y").spec
            mutate(value)
            with self.assertRaisesRegex(ValueError, "INVALID_SPEC"):
                sn.from_spec(value, {})

    def test_restored_figures_compose_and_keep_ticking_after_original_closes(self):
        """Retain imported ticking sources independently of their original figure."""
        source = input_table({"Key": d.long, "Y": d.double}, key_cols="Key")
        source.add(empty_table(1).update(["Key=0L", "Y=1.0"]))
        original = sn.line(source, "Key", "Y", row_id="Key")
        restored = sn.from_spec(original.spec, original.tables)
        combined = restored / original
        tables = combined.tables
        original.close()
        source.add(empty_table(1).update(["Key=1L", "Y=2.0"]))
        self.assertEqual(4, len(rows(tables["marks"])))
        self.assertEqual(2, len(rows(restored.tables["marks"])))
        with self.assertRaisesRegex(ValueError, "SOURCE_UNAVAILABLE"):
            restored.update_layers(y="OtherColumn")

    def test_external_arrow_conversion_protocol(self):
        """Accept Arrow-convertible sources without depending on their library."""
        import pyarrow as pa

        class ArrowConvertible:
            def to_arrow(self):
                """Provide the test source through the public Arrow protocol."""
                return pa.table({"X": [1], "Y": [2.5]})

        figure = sn.line(ArrowConvertible(), "X", "Y")
        self.assertEqual(2.5, rows(figure.tables["marks"])[0]["F0"])
