"""Resolve construction descriptors before any exported tables are materialized."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Literal, TypeAlias, cast

from .errors import Json, SonarError
from .sources import Source
from .spec import Axis, Channel, Layer, Layout, Pane, Spec
from .mark_transforms import extra_channels, validate_mark
from deephaven.table import Table

NUMERIC = {
    "byte",
    "short",
    "int",
    "long",
    "float",
    "double",
    "java.math.BigDecimal",
    "java.math.BigInteger",
}
TIME = {
    "java.time.Instant",
    "java.time.ZonedDateTime",
    "java.time.LocalDate",
    "java.time.LocalTime",
}
CATEGORY = {"java.lang.String", "char", "java.lang.Boolean", "boolean"}
Option: TypeAlias = Json | Axis | Table


@dataclass(frozen=True)
class Resolved:
    """Carry a normalized source and its initial layer and pane descriptors."""

    source: Source
    layer: Layer
    pane: Pane


def slot_type(dtype: str) -> Literal["f64", "i64", "cat"]:
    """Choose the lossless scalar transport family for a supported dtype."""
    if dtype in TIME or dtype == "long":
        return "i64"
    if dtype in NUMERIC:
        return "f64"
    if dtype in CATEGORY:
        return "cat"
    raise SonarError("UNSUPPORTED_COLUMN_TYPE", f"Cannot plot scalar type {dtype}")


def axis_type(dtype: str) -> Literal["linear", "time", "category"]:
    """Infer an axis scale family from a resolved column dtype."""
    if dtype in TIME:
        return "time"
    return "linear" if dtype in NUMERIC else "category"


def allocate_slots(channels: Mapping[str, str], source: Source) -> dict[str, Channel]:
    """Validate channel columns and allocate densely packed typed slots."""
    counts = {"f64": 0, "i64": 0, "cat": 0}
    prefixes = {"f64": "F", "i64": "I", "cat": "C"}
    result: dict[str, Channel] = {}
    for name, col in channels.items():
        if col not in source.table.definition:
            raise SonarError("COLUMN_NOT_FOUND", f"Unknown {name} column: {col}")
        dtype = str(source.table.definition[col].data_type.j_name)
        kind = slot_type(dtype)
        result[name] = Channel(col, f"{prefixes[kind]}{counts[kind]}", kind, dtype)
        counts[kind] += 1
    return result


def resolve_axis(value: Option, default: str) -> tuple[str, Axis]:
    """Normalize an axis name, side shorthand, or explicit definition."""
    from .streaming import streaming_axis

    if isinstance(value, Axis):
        return default, streaming_axis(value)
    if isinstance(value, dict):
        props = dict(value)
        kind = cast(
            Literal["auto", "linear", "log", "time", "category"],
            props.pop("type", "auto"),
        )
        side = cast(
            Literal["left", "right", "top", "bottom"] | None, props.pop("side", None)
        )
        return default, streaming_axis(Axis(kind, side, props))
    if isinstance(value, str):
        if value in ("right", "left", "top", "bottom"):
            name = default if value in ("left", "bottom") else f"{default}_{value}"
            return name, Axis(
                side=cast(Literal["left", "right", "top", "bottom"], value)
            )
        return value, Axis()
    raise SonarError("INVALID_AXIS", "An axis must be a name, dict or sn.axis(...)")


def infer_axes(
    channels: Mapping[str, Channel], axes: dict[str, Axis], names: dict[str, str]
) -> None:
    """Fill automatic axis types from their positional channels."""
    for channel, name in names.items():
        current = axes[name]
        if channel in channels and current.type == "auto":
            axes[name] = replace(current, type=axis_type(channels[channel].dtype))


def resolve_channels(
    source: Source,
    kind: str,
    channels: Mapping[str, str],
    options: Mapping[str, Option],
) -> Resolved:
    """Resolve a mark's columns, grouping metadata, and named axes."""
    if not kind or not channels:
        raise SonarError(
            "INVALID_MARK", "Marks require a kind and at least one channel"
        )
    resolved = allocate_slots(channels, source)
    validate_mark(
        source,
        kind,
        resolved,
        {
            key: value
            for key, value in options.items()
            if not isinstance(value, (Axis, Table))
        },
    )
    resolved = extra_channels(source, kind, resolved)
    axes: dict[str, Axis] = {}
    names: dict[str, str] = {}
    for channel in ("x", "y"):
        name, definition = resolve_axis(
            options.get(f"{channel}_axis", channel), channel
        )
        names[channel] = name
        axes[name] = definition
    infer_axes(resolved, axes, names)
    if "calendar" in options or "session_shading" in options:
        current = axes[names["x"]]
        axes[names["x"]] = replace(
            current,
            options={
                **current.options,
                **{
                    name: cast(Json, options[name])
                    for name in ("calendar", "session_shading")
                    if name in options
                },
            },
        )
    properties = {
        key: value
        for key, value in options.items()
        if key not in ("x_axis", "y_axis") and not isinstance(value, (Axis, Table))
    }
    layer = Layer(
        0,
        kind,
        resolved,
        source.by,
        tuple(str(source.table.definition[c].data_type.j_name) for c in source.by),
        names["x"],
        names["y"],
        properties,
    )
    return Resolved(source, layer, Pane("p0", (0,), axes))


def emit_spec(resolved: Resolved) -> Spec:
    """Wrap one resolved mark in the initial single-pane spec."""
    return Spec(
        version=1,
        layout=Layout("pane", pane="p0"),
        panes=(resolved.pane,),
        layers=(resolved.layer,),
    )
