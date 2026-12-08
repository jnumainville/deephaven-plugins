"""Dashboard-style source filtering for one figure connection.

Layers opt in with ``filter_by`` / ``required_filter_by``. The figure advertises
the union of those columns to the client, which sends string (or JSON scalar)
values from dashboard input filters, linker links or the Python view
controller. Each connection then rebuilds its own ``marks`` and ``keys`` from
filtered sources; values are converted per column type into engine filters,
never interpolated into query strings unescaped.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
import math
import re
from typing import cast

from deephaven import filters
from deephaven.filters import ColumnName, Filter

from .errors import Json, SonarError
from .sources import Binding, Source
from .spec import Spec

FILTER_OPTIONS = ("filter_by", "required_filter_by")
INTEGER_BOUNDS = {
    "byte": 2**7,
    "short": 2**15,
    "int": 2**31,
    "long": 2**63,
    "java.lang.Byte": 2**7,
    "java.lang.Short": 2**15,
    "java.lang.Integer": 2**31,
    "java.lang.Long": 2**63,
}
FLOAT_TYPES = ("float", "double", "java.lang.Float", "java.lang.Double")
BOOLEAN_TYPES = ("boolean", "java.lang.Boolean")
CHAR_TYPES = ("char", "java.lang.Character")
STRING_TYPE = "java.lang.String"
INSTANT_TYPE = "java.time.Instant"
SUPPORTED_TYPES = frozenset(
    (*INTEGER_BOUNDS, *FLOAT_TYPES, *BOOLEAN_TYPES, *CHAR_TYPES)
) | {STRING_TYPE, INSTANT_TYPE}


@dataclass(frozen=True)
class FilterColumn:
    """One advertised filter column.

    ``type`` is the Deephaven column type name the dashboard matches input
    filters against. ``required`` columns gate the figure: until every required
    column has a value, the connection exports empty tables.
    """

    name: str
    type: str
    required: bool

    def to_json(self) -> dict[str, Json]:
        """Describe this column in the FIGURE message."""
        return {"name": self.name, "type": self.type, "required": self.required}


def normalize_filter_option(
    name: str, value: object, by: Sequence[str], columns: Sequence[str]
) -> list[str]:
    """Normalize a constructor ``filter_by`` value to a list of source column names.

    ``True`` selects the trace (``by`` and partition key) columns; ``None`` and
    ``False`` select nothing.
    """
    if value is None or value is False:
        return []
    if value is True:
        if not by:
            raise SonarError("INVALID_FILTER", f"{name}=True requires by columns")
        selected = list(by)
    elif isinstance(value, str):
        selected = [value]
    elif isinstance(value, Sequence) and all(isinstance(v, str) for v in value):
        selected = list(value)
    else:
        raise SonarError(
            "INVALID_FILTER", f"{name} must be a column name, list of names or bool"
        )
    missing = [column for column in selected if column not in columns]
    if missing:
        raise SonarError("COLUMN_NOT_FOUND", f"Unknown {name} columns: {missing}")
    return list(dict.fromkeys(selected))


def layer_filter_columns(options: Mapping[str, Json]) -> tuple[list[str], list[str]]:
    """Validate and return a layer's (optional, required) filter column lists."""
    result: list[list[str]] = []
    for name in FILTER_OPTIONS:
        value = options.get(name, [])
        if (
            not isinstance(value, list)
            or any(not isinstance(v, str) or v == "" for v in value)
            or len(value) != len(set(value))
        ):
            raise SonarError("INVALID_FILTER", f"{name} must be unique column names")
        result.append([str(v) for v in value])
    optional, required = result
    overlap = set(optional) & set(required)
    if overlap:
        raise SonarError(
            "INVALID_FILTER",
            f"Columns cannot be both filter_by and required_filter_by: {sorted(overlap)}",
        )
    return optional, required


def figure_filters(
    spec: Spec, bindings: Mapping[int, Binding]
) -> tuple[FilterColumn, ...]:
    """Union every layer's filter columns, checking sources and consistent types."""
    found: dict[str, FilterColumn] = {}
    for layer in spec.layers:
        optional, required = layer_filter_columns(layer.options)
        binding = bindings.get(layer.id)
        for column in (*optional, *required):
            if not isinstance(binding, Source):
                raise SonarError(
                    "INVALID_FILTER", "Imported layers cannot declare filter columns"
                )
            if column not in binding.table.definition:
                raise SonarError("COLUMN_NOT_FOUND", f"Unknown filter column: {column}")
            kind = str(binding.table.definition[column].data_type.j_name)
            if kind not in SUPPORTED_TYPES:
                raise SonarError(
                    "INVALID_FILTER", f"Unsupported filter column type: {column} {kind}"
                )
            previous = found.get(column)
            if previous is not None and previous.type != kind:
                raise SonarError(
                    "INVALID_FILTER", f"Filter column {column} has conflicting types"
                )
            found[column] = FilterColumn(
                column,
                kind,
                column in required or (previous is not None and previous.required),
            )
    return tuple(found.values())


def _integer(column: FilterColumn, text: str) -> str:
    """Return a range-checked integer comparison clause."""
    if re.fullmatch(r"-?\d+", text) is None:
        raise SonarError("INVALID_FILTER", f"{column.name} expects an integer")
    number = int(text)
    bound = INTEGER_BOUNDS[column.type]
    if not -bound <= number < bound:
        raise SonarError("INVALID_FILTER", f"{column.name} value is out of range")
    suffix = "L" if column.type in ("long", "java.lang.Long") else ""
    return f"{column.name} == {number}{suffix}"


def _floating(column: FilterColumn, text: str) -> str:
    """Return a finite floating comparison clause at the column's precision."""
    try:
        number = float(text)
    except ValueError as error:
        raise SonarError("INVALID_FILTER", f"{column.name} expects a number") from error
    if not math.isfinite(number):
        raise SonarError("INVALID_FILTER", f"{column.name} expects a finite number")
    cast = "(float)" if column.type in ("float", "java.lang.Float") else "(double)"
    return f"{column.name} == {cast}{number!r}"


def _instant(column: FilterColumn, text: str) -> str:
    """Return an exact Instant comparison from epoch nanoseconds or an ISO string."""
    if re.fullmatch(r"-?\d+", text) is not None:
        nanos = int(text)
    else:
        from deephaven.time import to_j_instant

        try:
            instant = to_j_instant(text)
        except Exception as error:  # noqa: BLE001 -- Report any parse failure uniformly.
            raise SonarError(
                "INVALID_FILTER", f"{column.name} expects an Instant"
            ) from error
        if instant is None:
            raise SonarError("INVALID_FILTER", f"{column.name} expects an Instant")
        nanos = instant.getEpochSecond() * 1_000_000_000 + instant.getNano()
    if not -(2**63) <= nanos < 2**63:
        raise SonarError("INVALID_FILTER", f"{column.name} value is out of range")
    return f"{column.name} == epochNanosToInstant({nanos}L)"


def filter_condition(column: FilterColumn, value: Json) -> Filter:
    """Convert one client value to an engine filter for the column's type.

    ``None`` matches null cells. Strings compare through a literal filter, so
    arbitrary text never becomes query-language source; other types are parsed
    and range-checked before forming a numeric or boolean clause.
    """
    if column.type == STRING_TYPE and value is not None:
        if isinstance(value, (dict, list)):
            raise SonarError("INVALID_FILTER", f"{column.name} expects a scalar value")
        return filters.eq(ColumnName(column.name), str(value))
    return cast(Filter, Filter.from_(_clause(column, value)))


def _clause(column: FilterColumn, value: Json) -> str:
    """Build a validated query clause for a non-string filter column."""
    if value is None:
        return f"isNull({column.name})"
    if isinstance(value, (dict, list)):
        raise SonarError("INVALID_FILTER", f"{column.name} expects a scalar value")
    text = str(value).lower() if isinstance(value, bool) else str(value)
    if column.type in INTEGER_BOUNDS:
        return _integer(column, text.strip())
    if column.type in FLOAT_TYPES:
        return _floating(column, text.strip())
    if column.type in BOOLEAN_TYPES:
        if text.strip().lower() not in ("true", "false"):
            raise SonarError("INVALID_FILTER", f"{column.name} expects true or false")
        return f"{column.name} == {text.strip().lower()}"
    if column.type in CHAR_TYPES:
        if len(text) != 1:
            raise SonarError("INVALID_FILTER", f"{column.name} expects one character")
        return f"{column.name} == (char){ord(text)}"
    return _instant(column, text.strip())


def parse_filter_values(
    columns: Mapping[str, FilterColumn], values: object
) -> dict[str, Json]:
    """Validate a ``{column: value}`` message; empty strings unset a column."""
    if not isinstance(values, dict):
        raise SonarError("INVALID_FILTER", "filters must be an object")
    result: dict[str, Json] = {}
    for name, value in values.items():
        if name not in columns:
            raise SonarError("INVALID_FILTER", f"Unknown filter column: {name}")
        if value == "":
            continue
        if value is not None and not isinstance(value, (str, int, float, bool)):
            raise SonarError("INVALID_FILTER", f"{name} expects a scalar value")
        filter_condition(columns[name], value)
        result[name] = value
    return result


def missing_required(
    columns: Mapping[str, FilterColumn], values: Mapping[str, Json]
) -> list[str]:
    """Return required columns without a value; non-empty means the figure is gated."""
    return [
        name
        for name, column in columns.items()
        if column.required and name not in values
    ]


def filter_sources(
    spec: Spec,
    sources: Mapping[int, Source],
    filter_columns: Sequence[FilterColumn],
    values: Mapping[str, Json],
) -> dict[int, Source]:
    """Filter each layer's source by the values of the columns it declared.

    A gated figure (missing a required value) filters every source to zero rows
    so no unfiltered data is computed into or sent over the transport.
    """
    columns = {column.name: column for column in filter_columns}
    gated = bool(missing_required(columns, values))
    result: dict[int, Source] = {}
    for layer in spec.layers:
        source = sources.get(layer.id)
        if source is None:
            continue
        if gated:
            result[layer.id] = replace(source, table=source.table.head(0))
            continue
        optional, required = layer_filter_columns(layer.options)
        conditions = [
            filter_condition(columns[name], values[name])
            for name in (*optional, *required)
            if name in values
        ]
        result[layer.id] = (
            replace(source, table=source.table.where(conditions))
            if conditions
            else source
        )
    return result
