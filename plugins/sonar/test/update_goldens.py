"""Explicit snapshot regeneration: python -m test.update_goldens."""

import json

from .test_foundation import CHARTS, HERE, fixture, sn, table_schema, rows
from deephaven import empty_table
from deephaven.plot.sonar import formulas as f


def main() -> None:
    """Regenerate shortcut specs, transport schemas, and engine hash vectors."""
    directory = HERE / "golden"
    directory.mkdir(exist_ok=True)
    source = fixture()
    for kind, chart in CHARTS.items():
        columns = ["X", "O", "H", "L", "C"] if len(chart.channels) == 5 else ["X", "Y"]
        figure = getattr(sn, kind)(
            source, **dict(zip(chart.channels, columns)), by="Sym"
        )
        value = {
            "spec": figure.spec,
            "tables": {
                name: table_schema(table) for name, table in figure.tables.items()
            },
        }
        (directory / f"{kind}.json").write_text(json.dumps(value, indent=2) + "\n")
    vectors = []
    for value in (None, "", "null", "A", "a:b;V", "\U0001f600"):
        encoded = "java.lang.String:"
        encoded += (
            "N;"
            if value is None
            else f"V{len(value.encode('utf-16-le')) // 2}:{value};"
        )
        vectors.append(
            {
                "value": value,
                "encoded": encoded,
                "id": rows(empty_table(1).update(f"Id={f.hash64(f.literal(encoded))}"))[
                    0
                ]["Id"],
            }
        )
    (HERE / "hash_vectors.json").write_text(json.dumps(vectors, indent=2) + "\n")


if __name__ == "__main__":
    main()
