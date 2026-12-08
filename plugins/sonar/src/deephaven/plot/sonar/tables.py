"""Materialize exactly two exported tables using engine operations, never Python listeners."""

from __future__ import annotations

from dataclasses import dataclass, replace
from collections.abc import Mapping
from typing import cast

import jpy
from deephaven import agg
from deephaven.updateby import cum_sum
from deephaven.table import Table
from deephaven.table_factory import merge
from deephaven.update_graph import auto_locking_ctx

from . import formulas as f
from .sources import Binding, Imported, Source
from .spec import Axis, Layer, Spec
from .calendar import (
    business_expression,
    calendar_sessions,
    layer_calendars,
    session_keys,
)
from .mark_transforms import prepare_table
from .styling import group_styles, has_group_styles, style_column
from .group_style_options import key_channels
from .style_channels import STYLE_CHANNELS
from .interactions import group_stats, requested_stats
from .errors import Json

MARK_BASE = {
    "Layer": "int",
    "GroupId": "long",
    "Lod": "int",
    "RowIdHi": "int",
    "RowIdLo": "int",
}
KEY_BASE = {
    "Kind": "int",
    "Layer": "int",
    "Axis": "java.lang.String",
    "Id": "long",
    "Key": "java.lang.String",
    "Label": "java.lang.String",
    "Order": "long",
}
NULLS = {
    "int": "NULL_INT",
    "long": "NULL_LONG",
    "double": "Double.NaN",
    "java.lang.String": "(String)null",
}


@dataclass(frozen=True)
class Prepared:
    """Carry one layer's projected marks and dictionaries before transport merging."""

    layer: Layer
    table: Table
    keys: tuple[Table, ...]
    categories: tuple[str, ...]
    row_id: str


def table_schema(table: Table) -> dict[str, str]:
    """Describe engine columns using portable Java dtype names."""
    return {name: str(col.data_type.j_name) for name, col in table.definition.items()}


def required_schemas(spec: Spec) -> tuple[dict[str, str], dict[str, str]]:
    """Compute the merged marks and keys schemas across all layers."""
    marks, keys = dict(MARK_BASE), dict(KEY_BASE)
    for layer in spec.layers:
        keys.update(
            {
                f"Stat_{name}": "java.lang.String"
                for name in requested_stats(layer, spec.options)
            }
        )
        if layer.options.get("style_keys"):
            keys.update(
                {
                    style_column(name): "double"
                    if channel.numeric
                    else "java.lang.String"
                    for name in key_channels(layer)
                    for channel in (STYLE_CHANNELS[name],)
                }
            )
        for channel in layer.channels.values():
            if channel.type == "i64":
                marks.update({channel.slot + "Hi": "int", channel.slot + "Lo": "int"})
            else:
                marks[channel.slot] = "double" if channel.type == "f64" else "long"
        keys.update({f"B{i}": "java.lang.String" for i in range(len(layer.by))})
    return marks, keys


def _align(table: Table, schema: Mapping[str, str]) -> Table:
    """Pad unused slots with typed nulls and order transport columns."""
    missing = [
        f"{name}={NULLS[dtype]}"
        for name, dtype in schema.items()
        if name not in table.definition
    ]
    return cast(Table, table.update_view(missing).view(list(schema)))


def _keys(
    table: Table,
    columns: tuple[tuple[str, str], ...],
    layer: int,
    axis: str,
    kind: int,
    ranked: bool = False,
    styles: tuple[str, ...] = (),
    stats: tuple[str, ...] = (),
) -> Table:
    """Build a ticking group or category dictionary with stable encoded keys."""
    distinct = (
        table
        if ranked
        else (
            table.select_distinct([name for name, _ in columns])
            if columns
            else table.head(1)
        )
    )
    key = f.tuple_key(columns)
    labels = [f"java.lang.String.valueOf({name})" for name, _ in columns]
    label = ' + " / " + '.join(labels) if labels else '""'
    values = (
        [
            f"B{i}=isNull({name}) ? (String)null : java.lang.String.valueOf({name})"
            for i, (name, _) in enumerate(columns)
        ]
        if kind == 0
        else []
    )
    __sn_order = jpy.get_type("java.util.concurrent.atomic.AtomicLong")()
    distinct = (
        distinct.update_view("Order=1L").update_by(cum_sum("Order"))
        if ranked
        else distinct.update("Order=__sn_order.getAndIncrement()")
    )
    return cast(
        Table,
        distinct.view(
            [
                f"Kind=(int){kind}",
                f"Layer=(int){layer}",
                f"Axis={f.literal(axis)}",
                f"Key={key}",
                f"Id={f.hash64('Key')}",
                f"Label={label}",
                "Order",
                *values,
                *[style_column(name) for name in styles],
                *[f"Stat_{name}" for name in stats],
            ]
        ),
    )


def _prepare(
    layer: Layer,
    source: Source,
    options: Mapping[str, Json],
    calendars: Mapping[str, Axis],
) -> Prepared:
    """Project one source into collision-safe mark slots and dictionaries."""
    prefix = "__sn_"
    while any(name.startswith(prefix) for name in source.table.definition):
        prefix += "_"
    by = tuple((f"{prefix}b{i}", dtype) for i, dtype in enumerate(layer.by_types))
    expressions = [f"{prefix}row={f.column(source.row_id)}"]
    expressions += [
        f"{name}={f.column(original)}" for (name, _), original in zip(by, layer.by)
    ]
    channel_names = {name: f"{prefix}v{i}" for i, name in enumerate(layer.channels)}
    expressions += [
        f"{channel_names[name]}={f.column(channel.column)}"
        for name, channel in layer.channels.items()
    ]
    table = prepare_table(source, layer).view(expressions)
    styled = has_group_styles(source, layer)
    groups = table
    if styled:
        distinct = (
            source.table.select_distinct(list(source.by))
            if source.by
            else source.table.head(1).view([])
        )
        groups = group_styles(source, layer, distinct).view(
            [
                *[
                    f"{alias}={f.column(name)}"
                    for (alias, _), name in zip(by, source.by)
                ],
                *[style_column(name) for name in key_channels(layer)],
            ]
        )
    stats = requested_stats(layer, options)
    if stats:
        names = [name for name, _ in by]
        statistics = group_stats(
            table, names, channel_names.get("y", channel_names.get("high")), stats
        )
        groups = (
            groups
            if styled
            else (table.select_distinct(names) if names else table.head(1).view([]))
        )
        groups = groups.natural_join(
            statistics, on=names, joins=[f"Stat_{name}" for name in stats]
        )
    keys = [
        _keys(
            groups,
            by,
            layer.id,
            "",
            0,
            ranked=styled or bool(stats),
            styles=key_channels(layer),
            stats=stats,
        )
    ]
    table = table.update_view(f"{prefix}group={f.hash64(f.tuple_key(by))}")
    categories = []
    for name, channel in layer.channels.items():
        col = channel_names[name]
        if channel.type == "cat":
            axis = {"x": layer.x_axis, "y": layer.y_axis}.get(name, f"@{name}")
            ranked = (
                layer.mark == "bar"
                and name in ("x", "y")
                and (layer.options.get("category_order") == "value")
            )
            dictionary = table
            if ranked:
                amount = prefix + "amount"
                value = layer.channels["y" if name == "x" else "x"].column
                dictionary = (
                    source.table.agg_by(
                        agg.sum_(f"{amount}={value}"), by=channel.column
                    )
                    .sort_descending(amount)
                    .view([f"{col}={f.column(channel.column)}", amount])
                )
            keys.append(
                _keys(dictionary, ((col, channel.dtype),), layer.id, axis, 1, ranked)
            )
            table = table.update_view(
                f"{channel.slot}={f.hash64(f.tuple_key(((col, channel.dtype),)))}"
            )
            categories.append(channel.slot)
        elif channel.type == "i64":
            expression = (
                business_expression(col, channel, calendars[name])
                if name in calendars
                else f.scalar(col, channel.dtype)
            )
            table = table.update_view(f.i64_split(expression, channel.slot))
        else:
            table = table.update_view(f"{channel.slot}={f.as_double(col)}")
    table = table.update_view(
        [
            f"Layer=(int){layer.id}",
            f"GroupId={prefix}group",
            "Lod=(int)0",
            *f.i64_split(prefix + "row", "RowId"),
        ]
    )
    return Prepared(layer, table, tuple(keys), tuple(categories), prefix + "row")


def _collision_guard(keys: Table) -> Table:
    """Reject distinct encoded keys sharing a transport hash."""
    # Count distinct encoded tuples, not mark rows or repeated group rows.
    tuples = keys.select_distinct(["Id", "Key"])
    return cast(
        Table,
        tuples.count_by("__sn_count", by="Id")
        .update(
            f"__sn_checked={f.checked_id('Id', '__sn_count', 'GROUP_HASH_COLLISION')}"
        )
        .view(["Id", "__sn_checked"]),
    )


def build_tables(spec: Spec, sources: Mapping[int, Source]) -> dict[str, Table]:
    """Build the merged transport boundary; all ticking work stays in the engine."""
    with auto_locking_ctx(*(source.table for source in sources.values())):
        calendars = {layer.id: layer_calendars(spec, layer) for layer in spec.layers}
        prepared = [
            _prepare(layer, sources[layer.id], spec.options, calendars[layer.id])
            for layer in spec.layers
        ]
        marks_schema, keys_schema = required_schemas(spec)
        schedules: dict[str, Table] = {}
        calendar_keys = []
        for pane in spec.panes:
            for name, axis in pane.axes.items():
                calendar_name = axis.options.get("calendar")
                if not calendar_name:
                    continue
                label = str(calendar_name)
                if label not in schedules:
                    schedules[label] = calendar_sessions(axis)
                for id in pane.layers:
                    if id in sources:
                        calendar_keys.append(
                            session_keys(schedules[label], id, name, axis)
                        )
        keys = merge(
            [
                _align(key, keys_schema)
                for key in [*(key for p in prepared for key in p.keys), *calendar_keys]
            ]
        )
        guard = _collision_guard(keys)
        keys = (
            keys.natural_join(guard, on="Id", joins="__sn_checked")
            .update_view("Id=__sn_checked")
            .view(list(keys_schema))
        )
        marks = []
        for p in prepared:
            table = (
                p.table.natural_join(guard, on="GroupId=Id", joins="__sn_checked")
                .update_view("GroupId=__sn_checked")
                .drop_columns("__sn_checked")
            )
            for slot in p.categories:
                table = (
                    table.natural_join(guard, on=f"{slot}=Id", joins="__sn_checked")
                    .update_view(f"{slot}=__sn_checked")
                    .drop_columns("__sn_checked")
                )
            marks.append(_align(table, marks_schema))
        return {"marks": cast(Table, merge(marks)), "keys": cast(Table, keys)}


def transport_tables(
    spec: Spec, bindings: Mapping[int, Binding], sources: Mapping[int, Source]
) -> dict[str, Table]:
    """Merge source-backed and imported layers into the two transport tables.

    ``sources`` are the (possibly filtered) source-backed layers to build;
    imported layers are re-keyed from their original figure's tables.
    """
    parts: list[dict[str, Table]] = []
    if sources:
        subset = replace(spec, layers=tuple(l for l in spec.layers if l.id in sources))
        parts.append(build_tables(subset, dict(sources)))
    for layer in spec.layers:
        binding = bindings[layer.id]
        if isinstance(binding, Imported):
            parts.append(
                {
                    name: table.where(f"Layer == {binding.layer}").update_view(
                        f"Layer={layer.id}"
                    )
                    for name, table in binding.tables.items()
                }
            )
    schemas = dict(zip(("marks", "keys"), required_schemas(spec)))
    with auto_locking_ctx(*(table for part in parts for table in part.values())):
        return {
            name: cast(Table, merge([_align(part[name], schema) for part in parts]))
            for name, schema in schemas.items()
        }
