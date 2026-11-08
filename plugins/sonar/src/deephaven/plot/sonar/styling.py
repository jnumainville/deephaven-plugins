"""Normalize optional styling once; all refreshing evaluation stays in the engine."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
import math
import re
from typing import cast

from deephaven.table import Table
from deephaven import agg
from deephaven.updateby import cum_sum

from . import formulas as f
from .errors import Json, SonarError
from .sources import Source
from .spec import Layer
from .style_channels import STYLE_CHANNELS, STYLE_SUFFIXES
from .group_style_options import map_channels, normalize_maps, key_channels


def style_column(name: str) -> str:
    """Name an optional transport field carrying a resolved group override."""
    return "Style_" + name


def expression(value: Json, numeric: bool) -> str:
    """Encode a literal style without interpolating it as executable Java."""
    if value is None:
        return "NULL_DOUBLE" if numeric else "(String)null"
    if numeric:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise SonarError("INVALID_STYLE", "Numeric style literals must be numbers")
        return str(float(value))
    if not isinstance(value, str):
        raise SonarError("INVALID_STYLE", "Style literals must be strings")
    return f.literal(value)


def is_formula(name: str, value: str) -> bool:
    """Distinguish engine expressions from CSS functions and SVG path literals."""
    if STYLE_CHANNELS[name].numeric:
        return True
    if name == "color" and re.match(
        r"^(?:#|(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color|color-mix|var)\()",
        value,
        re.IGNORECASE,
    ):
        return False
    if name == "color":
        return bool(re.search(r"[+*/?=()]|`", value))
    return bool(re.search(r"[?=]|`|\w+\.\w+\(", value))


def normalize_styles(
    source: Source, channels: Mapping[str, str], options: Mapping[str, object]
) -> tuple[Source, dict[str, str], dict[str, Json]]:
    """Resolve formula columns and retain live maps outside the JSON wire spec."""
    mapping = dict(channels)
    maps, unified, properties = normalize_maps(source, options)
    formulas = []
    prefix = "__sn_style_"
    while any(col.startswith(prefix) for col in source.table.definition):
        prefix += "_"
    for name, value in options.items():
        if name in ("style_map", "by_style") or isinstance(value, Table):
            continue
        properties[name] = cast(Json, value)
        if name not in STYLE_CHANNELS:
            continue
        if isinstance(value, str) and value in source.table.definition:
            col = prefix + name
            formulas.append(f"{col}={f.column(value)}")
            mapping[name] = col
            properties[f"{name}_label"] = value
        elif isinstance(value, str) and is_formula(name, value):
            col = prefix + name
            formulas.append(f"{col}={value}")
            mapping[name] = col
            if name == "color" and "color_map" not in options:
                properties["color_map"] = "identity"
        else:
            expression(cast(Json, value), STYLE_CHANNELS[name].numeric)
            mapping.pop(name, None)
        if name in mapping:
            properties.pop(name, None)
    table = source.table.update_view(formulas) if formulas else source.table
    table = transform_styles(table, mapping, properties, prefix)
    group_columns = partition_group_channels(source, mapping, options)
    normalized = replace(
        source,
        table=table,
        style_maps=maps,
        style_columns=group_columns,
        style_map=unified,
    )
    validate_options(properties)
    return normalized, mapping, properties


def partition_group_channels(
    source: Source, mapping: dict[str, str], options: Mapping[str, object]
) -> dict[str, str]:
    """Keep constant stroke/symbol values in keys instead of repeating them in marks."""
    group_columns = dict(source.style_columns)
    for name, descriptor in STYLE_CHANNELS.items():
        if descriptor.per_row:
            continue
        if name in mapping:
            group_columns[name] = mapping.pop(name)
        elif name in options:
            group_columns.pop(name, None)
    return group_columns


def transform_styles(
    table: Table,
    mapping: dict[str, str],
    properties: dict[str, Json],
    prefix: str,
) -> Table:
    """Build only requested engine color-distribution transforms."""
    if properties.get("color_scale") == "eq_hist":
        if "color" not in mapping:
            raise SonarError(
                "INVALID_STYLE", "eq_hist requires a numeric color channel"
            )
        color = mapping["color"]
        count, total, original, percentile = (
            prefix + s for s in ("count", "total", "count0", "cdf")
        )
        distribution = (
            table.where(f.finite_column(color))
            .count_by(count, by=color)
            .sort(color)
            .update_view(f"{original}={count}")
            .update_by(cum_sum(count))
        )
        distribution = distribution.natural_join(
            distribution.agg_by(agg.sum_(f"{total}={original}")), on=[]
        ).update_view(f"{percentile}=({count} - 0.5 * {original}) / {total}")
        table = table.natural_join(distribution, on=color, joins=percentile)
        mapping["color"] = percentile
        properties.update(
            color_scale="viridis", color_transform="eq_hist", color_domain=[0, 1]
        )
    return cast(Table, table)


def validate_options(options: Mapping[str, Json]) -> None:
    """Check configuration shapes before subscribing or compiling GPU resources."""
    for name, descriptor in STYLE_CHANNELS.items():
        for suffix in STYLE_SUFFIXES:
            value = options.get(f"{name}_{suffix}")
            if value is None:
                continue
            validate_collection(name, suffix, value)
        if name in options:
            validate_literal(name, options[name])
        if options.get(f"{name}_default") is not None:
            validate_literal(name, options[f"{name}_default"])
        if not descriptor.per_row and (
            options.get(f"{name}_scale") is not None
            or options.get(f"{name}_range") is not None
        ):
            raise SonarError(
                "INVALID_STYLE",
                f"{name} uses literal group styles, not continuous scales",
            )
        if descriptor.numeric and options.get(f"{name}_scale", "linear") != "linear":
            raise SonarError(
                "INVALID_STYLE", f"{name}_scale currently supports linear only"
            )


def validate_collection(name: str, suffix: str, value: Json) -> None:
    """Validate collection shapes and their resolved style outputs."""
    if suffix in ("sequence", "range"):
        if not isinstance(value, list) or not value:
            raise SonarError(
                "INVALID_STYLE", f"{name}_{suffix} must be a nonempty list"
            )
        if suffix == "range" and len(value) != 2:
            raise SonarError("INVALID_STYLE", f"{name}_range requires two endpoints")
        for item in value:
            validate_literal(name, item)
    if suffix == "map":
        if isinstance(value, dict):
            for item in value.values():
                validate_literal(name, item)
        elif value not in ("identity", "table"):
            raise SonarError(
                "INVALID_STYLE", f"{name}_map requires a dict, table or identity"
            )


def validate_literal(name: str, value: Json) -> None:
    """Validate style output literals before any browser resources are requested."""
    expression(value, STYLE_CHANNELS[name].numeric)
    if isinstance(value, (int, float)) and (
        not math.isfinite(value) or value < 0 or name == "opacity" and value > 1
    ):
        raise SonarError("INVALID_STYLE", f"Invalid {name} literal: {value}")


def group_styles(source: Source, layer: Layer, table: Table) -> Table:
    """Join only requested maps and apply ordered rules to distinct typed group keys."""
    result = table
    for name in key_channels(layer):
        descriptor = STYLE_CHANNELS[name]
        output = style_column(name)
        if name in source.style_columns:
            values = group_channel(source, name, output)
            result = result.natural_join(values, on=list(source.by), joins=output)
        else:
            result = result.update_view(
                f"{output}={expression(None, descriptor.numeric)}"
            )
        mapping = layer.options.get(name + "_map")
        if name in source.style_columns and isinstance(mapping, dict):
            mapped = expression(None, descriptor.numeric)
            for key, value in reversed(list(mapping.items())):
                mapped = (
                    f"java.lang.String.valueOf({output}).equals({f.literal(key)}) ? "
                    f"{expression(value, descriptor.numeric)} : ({mapped})"
                )
            result = result.update_view(f"{output}={mapped}")
        if name in source.style_maps:
            right = source.style_maps[name]
            joined = "__sn_map_" + name
            while joined in result.definition:
                joined += "_"
            result = result.natural_join(
                right, on=list(source.by), joins=f"{joined}={name}"
            )
            result = result.update_view(
                f"{output}=isNull({joined}) ? {output} : {joined}"
            )
        if descriptor.numeric:
            result = result.update_view(f"{output}={f.as_double(output)}")
    if source.style_map is not None:
        result = join_style_map(source, result)
    return apply_group_rules(layer, result)


def join_style_map(source: Source, result: Table) -> Table:
    """Join all unified outputs once, with explicit engine uniqueness validation."""
    table = source.style_map
    assert table is not None
    names = map_channels(source, table)
    prefix = "__sn_unified_"
    while any(
        name.startswith(prefix) for name in (*result.definition, *table.definition)
    ):
        prefix += "_"
    count = prefix + "count"
    counts = table.agg_by(
        [agg.first(name) for name in names] + [agg.count_(count)], by=list(source.by)
    )
    message = f.literal("INVALID_STYLE: style_map requires unique by keys")
    checked = counts.where(
        f'java.util.Objects.requireNonNull({count} == 1 ? "" : (String)null, '
        f"{message}).length() == 0"
    )
    result = result.natural_join(
        checked, on=list(source.by), joins=[f"{prefix}{name}={name}" for name in names]
    )
    return cast(
        Table,
        result.update_view(
            [
                f"{style_column(name)}=isNull({prefix}{name}) ? {style_column(name)} : "
                f"{f.as_double(prefix + name) if STYLE_CHANNELS[name].numeric else prefix + name}"
                for name in names
            ]
        ),
    )


def group_channel(source: Source, name: str, output: str) -> Table:
    """Validate constants on the dictionary branch, not the reusable raw source."""
    column = source.style_columns[name]
    count = "__sn_style_count"
    while count in source.table.definition:
        count += "_"
    values = source.table.agg_by(
        [
            agg.first(f"{output}={column}"),
            agg.count_distinct(f"{count}={column}", count_nulls=True),
        ],
        by=list(source.by),
    )
    message = f.literal(f"INVALID_STYLE: {name} must be constant within each group")
    return cast(
        Table,
        values.where(
            f'java.util.Objects.requireNonNull({count} <= 1 ? "" : (String)null, '
            f"{message}).length() == 0"
        ),
    )


def apply_group_rules(layer: Layer, result: Table) -> Table:
    """Apply validated rules in declaration order after mapped group defaults."""
    rules = layer.options.get("group_rules", [])
    if not isinstance(rules, list):
        raise SonarError("INVALID_STYLE", "group_rules must be an ordered list")
    for rule in rules:
        if not isinstance(rule, dict) or not isinstance(rule.get("where"), str):
            raise SonarError("INVALID_STYLE", "Rules require a Deephaven where formula")
        style = rule.get("style")
        if not isinstance(style, dict) or set(style) - set(STYLE_CHANNELS):
            raise SonarError("INVALID_STYLE", "Rules contain unknown styling channels")
        result = result.update_view(
            [
                f"{style_column(name)}=({rule['where']}) ? "
                f"{expression(value, STYLE_CHANNELS[name].numeric)} : {style_column(name)}"
                for name, value in style.items()
            ]
        )
    return cast(Table, result)


def has_group_styles(source: Source, layer: Layer) -> bool:
    """Avoid building any map/rule engine tables on the unused styling path."""
    return bool(
        source.style_map is not None
        or source.style_maps
        or source.style_columns
        or layer.options.get("group_rules")
    )
