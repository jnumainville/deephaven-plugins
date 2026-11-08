"""Validate group styling controls and describe sparse transport fields."""

from collections.abc import Mapping
from typing import cast

from deephaven.table import Table

from .errors import Json, SonarError
from .sources import Source
from .spec import Layer
from .style_channels import STYLE_CHANNELS


def map_channels(source: Source, table: Table) -> tuple[str, ...]:
    """Require original typed keys and registered compatible style outputs."""
    missing = set(source.by) - set(table.definition)
    if missing:
        raise SonarError("INVALID_STYLE", f"Style map requires keys {sorted(missing)}")
    for key in source.by:
        if table.definition[key].data_type != source.table.definition[key].data_type:
            raise SonarError(
                "INVALID_STYLE", f"Style map key {key} has an incompatible type"
            )
    outputs = tuple(
        name
        for name in STYLE_CHANNELS
        if name in table.definition and name not in source.by
    )
    if not outputs:
        raise SonarError(
            "INVALID_STYLE", "Style map requires at least one style output"
        )
    for name in outputs:
        dtype = str(table.definition[name].data_type.j_name)
        numeric = dtype in (
            "byte",
            "short",
            "int",
            "long",
            "float",
            "double",
            "java.math.BigDecimal",
            "java.math.BigInteger",
        )
        if (STYLE_CHANNELS[name].numeric and not numeric) or (
            not STYLE_CHANNELS[name].numeric and dtype != "java.lang.String"
        ):
            raise SonarError(
                "INVALID_STYLE", f"Style map output {name} has an incompatible type"
            )
    return outputs


def normalize_group_options(options: Mapping[str, object]) -> dict[str, Json]:
    """Normalize the public automatic-channel list before spec serialization."""
    if "by_style" not in options:
        return {}
    value = options["by_style"]
    if not isinstance(value, (list, tuple)) or any(
        not isinstance(name, str) or name not in STYLE_CHANNELS for name in value
    ):
        raise SonarError(
            "INVALID_STYLE", "by_style requires a list of registered style names"
        )
    if len(set(value)) != len(value):
        raise SonarError("INVALID_STYLE", "by_style contains duplicate channels")
    return {"by_style": cast(Json, list(value))}


def normalize_maps(
    source: Source, options: Mapping[str, object]
) -> tuple[dict[str, Table], Table | None, dict[str, Json]]:
    """Retain Table resources outside JSON and replace only explicitly patched maps."""
    unified = source.style_map
    maps = dict(source.style_maps)
    properties = normalize_group_options(options)
    for name, value in options.items():
        if name == "style_map":
            if value is not None and not isinstance(value, Table):
                raise SonarError("INVALID_STYLE", "style_map requires a Table or None")
            unified = value
            if unified is not None:
                map_channels(source, unified)
            properties[name] = "table" if unified is not None else None
        elif isinstance(value, Table):
            channel = name.removesuffix("_map")
            if channel not in STYLE_CHANNELS or name != channel + "_map":
                raise SonarError(
                    "INVALID_STYLE", "Tables are supported only as style maps"
                )
            missing = set((*source.by, channel)) - set(value.definition)
            if missing:
                raise SonarError(
                    "INVALID_STYLE", f"Map requires columns {sorted(missing)}"
                )
            map_channels(source, value.view([*source.by, channel]))
            maps[channel] = value
            properties[name] = "table"
        elif name.endswith("_map"):
            maps.pop(name.removesuffix("_map"), None)
    return maps, unified, properties


def key_channels(layer: Layer) -> tuple[str, ...]:
    """Read sparse requested fields, retaining compatibility with PR6 saved specs."""
    requested = layer.options.get("style_key_channels")
    if requested is None:
        return tuple(STYLE_CHANNELS) if layer.options.get("style_keys") else ()
    if not isinstance(requested, list) or any(
        not isinstance(name, str) or name not in STYLE_CHANNELS for name in requested
    ):
        raise SonarError("INVALID_STYLE", "Invalid style_key_channels")
    return tuple(cast(list[str], requested))


def group_metadata(source: Source, options: Mapping[str, Json]) -> dict[str, Json]:
    """Describe only map, column and rule outputs that need keys fields."""
    names = set(source.style_maps) | set(source.style_columns)
    if source.style_map is not None:
        names.update(map_channels(source, source.style_map))
        overlap = set(map_channels(source, source.style_map)) & set(source.style_maps)
        if overlap:
            raise SonarError(
                "INVALID_STYLE", f"Overlapping Table style maps: {sorted(overlap)}"
            )
    rules = options.get("group_rules", [])
    if not isinstance(rules, list):
        raise SonarError("INVALID_STYLE", "group_rules must be a list")
    for rule in rules:
        if not isinstance(rule, dict):
            raise SonarError("INVALID_STYLE", "Invalid group style rule")
        style = rule.get("style")
        if not isinstance(style, dict):
            raise SonarError("INVALID_STYLE", "Invalid group style rule")
        names.update(style)
    if names - set(STYLE_CHANNELS):
        raise SonarError("INVALID_STYLE", "Unknown group styling channels")
    if not names:
        return {}
    return {
        "style_keys": bool(names),
        "style_key_channels": [name for name in STYLE_CHANNELS if name in names],
    }
