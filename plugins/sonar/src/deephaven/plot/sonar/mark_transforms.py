"""Resolve mark-specific channels and execute their selected engine transforms."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
import math
from typing import cast

from deephaven import agg
from deephaven.table import Table
from deephaven.updateby import cum_sum

from .errors import Json, SonarError
from .sources import Source
from .spec import Channel, Layer
from .style_channels import STYLE_CHANNELS
from . import formulas as f


def prefix_for(source: Source) -> str:
    """Choose deterministic private names without shadowing source columns."""
    prefix = "__sn_mark_"
    while any(name.startswith(prefix) for name in source.table.definition):
        prefix += "_"
    return prefix


def extra_channels(
    source: Source, kind: str, channels: Mapping[str, Channel]
) -> dict[str, Channel]:
    """Declare derived numeric slots without building an unused engine pipeline."""
    result = dict(channels)
    prefix = prefix_for(source)
    names = (
        ("y", "x2", "y2")
        if kind == "histogram"
        else ("color",)
        if kind == "heatmap"
        else ()
    )
    if kind == "histogram":
        x = result["x"]
        result["x"] = replace(x, type="f64", dtype="double", slot="F0")
    if kind == "heatmap" and "color" in result:
        result["color"] = replace(result["color"], type="f64", dtype="double")
    if kind in ("bar", "area"):
        dimension = "x" if kind == "bar" and result["y"].type == "cat" else "y"
        endpoint = dimension + "2"
        if endpoint not in result:
            result[endpoint] = replace(result[dimension], column=prefix + endpoint)
    for name in names:
        if name in result:
            continue
        result[name] = Channel(prefix + name, "", "f64", "double")
    counts = {"f64": 0, "i64": 0, "cat": 0}
    prefixes = {"f64": "F", "i64": "I", "cat": "C"}
    for name, channel in result.items():
        result[name] = replace(
            channel, slot=f"{prefixes[channel.type]}{counts[channel.type]}"
        )
        counts[channel.type] += 1
    return result


def validate_mark(
    source: Source,
    kind: str,
    channels: Mapping[str, Channel],
    options: Mapping[str, Json],
) -> None:
    """Reject invalid implemented mark options before any client is opened."""
    required = {
        "line": ("x", "y"),
        "scatter": ("x", "y"),
        "bar": ("x", "y"),
        "area": ("x", "y"),
        "histogram": ("x",),
        "heatmap": ("x", "y"),
        "rect": ("x", "y", "x2", "y2"),
        "band": ("y", "y2"),
        "text": ("x", "y", "text"),
        "ohlc": ("x", "open", "high", "low", "close"),
        "candlestick": ("x", "open", "high", "low", "close"),
    }.get(kind, ())
    missing = set(required).difference(channels)
    if missing:
        raise SonarError("MISSING_CHANNEL", f"{kind} requires {sorted(missing)[0]}")
    if kind == "rule" and not any(name in channels for name in ("x", "y")):
        raise SonarError("MISSING_CHANNEL", "rule requires x or y")
    if kind in ("line", "area") and options.get("line_shape", "linear") not in (
        "linear",
        "hv",
        "vh",
        "hvh",
        "spline",
    ):
        raise SonarError("INVALID_OPTION", "Unknown line_shape")
    if kind in ("bar", "histogram") and options.get("barmode", "group") not in (
        "group",
        "overlay",
        "stack",
        "relative",
    ):
        raise SonarError("INVALID_OPTION", "Unknown barmode")
    if kind in ("bar", "area") and channels["x"].type == channels["y"].type == "cat":
        raise SonarError("INVALID_OPTION", "Bars/areas require a numeric value axis")
    if kind == "area" and channels["y"].type == "cat":
        raise SonarError("INVALID_OPTION", "Area y must be numeric")
    if kind == "histogram":
        validate_histogram(source, channels["x"], options)
    if kind == "heatmap":
        validate_heatmap(channels, options)
    if kind == "text":
        validate_text(channels, options)
    validate_gradient(kind, options)


def validate_gradient(kind: str, options: Mapping[str, Json]) -> None:
    """Validate opt-in layer-wide area fills before GPU resource creation."""
    if "fill_gradient" not in options and "fill_gradient_direction" not in options:
        return
    stops = options.get("fill_gradient")
    if (
        kind != "area"
        or not isinstance(stops, list)
        or len(stops) < 2
        or any(not isinstance(stop, str) or not stop.strip() for stop in stops)
    ):
        raise SonarError(
            "INVALID_STYLE",
            "fill_gradient requires an area and at least two CSS colors",
        )
    if options.get("fill_gradient_direction", "up") not in (
        "up",
        "down",
        "left",
        "right",
    ):
        raise SonarError("INVALID_STYLE", "Unknown fill_gradient_direction")


def validate_text(channels: Mapping[str, Channel], options: Mapping[str, Json]) -> None:
    """Validate rasterized label inputs before their spec reaches a browser."""
    size = options.get("font_size", 12)
    if (
        isinstance(size, bool)
        or not isinstance(size, (int, float))
        or not math.isfinite(size)
        or size <= 0
    ):
        raise SonarError("INVALID_OPTION", "font_size must be positive and finite")
    if channels["text"].dtype != "java.lang.String":
        raise SonarError(
            "INVALID_ANNOTATION", "Text annotations require a string channel"
        )


def validate_heatmap(
    channels: Mapping[str, Channel], options: Mapping[str, Json]
) -> None:
    """Check numeric cell values and the supported engine aggregation."""
    if options.get("agg", "sum") not in ("sum", "avg", "min", "max", "count"):
        raise SonarError("INVALID_OPTION", "Unknown heatmap aggregation")
    if "color" in channels and channels["color"].type == "cat":
        raise SonarError("INVALID_OPTION", "Heatmap color must be numeric")
    if set(channels) - {"x", "y", *STYLE_CHANNELS}:
        raise SonarError(
            "INVALID_OPTION", "Heatmap aggregation supports x, y and color channels"
        )


def histogram_range(value: Json) -> tuple[float, float] | None:
    """Validate explicit bin edges without narrowing arbitrary JSON by casting."""
    if value is None:
        return None
    if not isinstance(value, list) or len(value) != 2:
        raise SonarError(
            "INVALID_OPTION", "range must be two increasing finite numbers"
        )
    low, high = value
    if (
        isinstance(low, bool)
        or not isinstance(low, (int, float))
        or isinstance(high, bool)
        or not isinstance(high, (int, float))
    ):
        raise SonarError(
            "INVALID_OPTION", "range must be two increasing finite numbers"
        )
    if not math.isfinite(low) or not math.isfinite(high) or low >= high:
        raise SonarError(
            "INVALID_OPTION", "range must be two increasing finite numbers"
        )
    return float(low), float(high)


def validate_histogram(
    source: Source, channel: Channel, options: Mapping[str, Json]
) -> None:
    """Check supported binning and normalization options before building tables."""
    if channel.type == "cat" or channel.dtype.startswith("java.time."):
        raise SonarError("INVALID_OPTION", "Histogram x must be numeric")
    bins = options.get("bins", 20)
    if isinstance(bins, bool) or not isinstance(bins, int) or bins <= 0:
        raise SonarError("INVALID_OPTION", "bins must be a positive integer")
    bounds = histogram_range(options.get("range"))
    if source.table.size == 0 and bounds is None:
        raise SonarError("HISTOGRAM_RANGE_EMPTY", "An empty histogram requires range=")
    if options.get("histnorm", "") not in (
        "",
        "count",
        "probability",
        "percent",
        "density",
        "probability density",
    ):
        raise SonarError("INVALID_OPTION", "Unknown histnorm")
    if not isinstance(options.get("cumulative", False), bool):
        raise SonarError("INVALID_OPTION", "cumulative must be boolean")


def histogram(source: Source, layer: Layer) -> Table:
    """Keep per-group bins and normalization ticking entirely in the engine."""
    x = layer.channels["x"].column
    prefix = prefix_for(source)
    lo, hi, bucket, count = (prefix + s for s in ("lo", "hi", "bin", "count"))
    table = source.table.where(f.finite_column(x))
    bounds = histogram_range(layer.options.get("range"))
    if bounds is not None:
        table = table.update_view(f.histogram_bounds(prefix, bounds))
    else:
        limits = table.agg_by([agg.min_(f"{lo}={x}"), agg.max_(f"{hi}={x}")])
        table = table.natural_join(limits, on=[])
        table = table.update_view(f.histogram_bounds(prefix, None))
    bins = cast(int, layer.options.get("bins", 20))
    table = table.where(f.histogram_filter(x, prefix)).update_view(
        f.histogram_bin(x, prefix, bins)
    )
    table = aggregate_styled(
        table, layer, [*source.by, lo, hi, bucket], [agg.count_(count)], prefix
    )
    norm = layer.options.get("histnorm", "")
    if norm in ("probability", "percent", "probability density"):
        total = prefix + "total"
        table = table.natural_join(
            table.agg_by(agg.sum_(f"{total}={count}"), by=list(source.by)),
            on=list(source.by),
            joins=total,
        )
    if layer.options.get("cumulative", False):
        table = table.sort([*source.by, bucket]).update_by(
            cum_sum(count), by=list(source.by)
        )
    table = table.update_view(
        f.histogram_channels(
            {name: channel.column for name, channel in layer.channels.items()},
            prefix,
            bins,
            cast(str, norm),
        )
    )
    if layer.options.get("barmode") in ("stack", "relative"):
        y = layer.channels["y"].column
        baseline = layer.channels["y2"].column
        table = (
            table.sort([bucket, *source.by])
            .update_view(f.stack_columns(y, prefix)[:1])
            .update_by(cum_sum(y), by=[bucket])
            .update_view(f.stack_baseline(y, baseline, prefix))
        )
    return cast(Table, table)


def heatmap(source: Source, layer: Layer) -> Table:
    """Aggregate repeated cell coordinates, optionally using a mapped color column."""
    x, y = (layer.channels[name].column for name in ("x", "y"))
    color = layer.channels["color"].column
    operation = layer.options.get("agg", "sum")
    if color not in source.table.definition or operation == "count":
        aggregation = agg.count_(color)
    else:
        operations = {"sum": agg.sum_, "avg": agg.avg, "min": agg.min_, "max": agg.max_}
        aggregation = operations[cast(str, operation)](color)
    return aggregate_styled(
        source.table,
        layer,
        list(dict.fromkeys([*source.by, x, y])),
        [aggregation],
        prefix_for(source),
        skip=("color",),
    )


def aggregate_styled(
    table: Table,
    layer: Layer,
    by: list[str],
    aggregations: list[agg.Aggregation],
    prefix: str,
    skip: tuple[str, ...] = (),
) -> Table:
    """Preserve styles only when each aggregate cell/bin has one unambiguous value."""
    guards = []
    seen = set(by)
    for name in STYLE_CHANNELS:
        channel = layer.channels.get(name)
        if channel is None or channel.column in seen or name in skip:
            continue
        seen.add(channel.column)
        count = prefix + "distinct_" + name
        aggregations.extend(
            [
                agg.first(channel.column),
                agg.count_distinct(f"{count}={channel.column}", count_nulls=True),
            ]
        )
        message = f.literal(
            f"INVALID_STYLE: {name} must be constant within each aggregate bin/cell"
        )
        guards.append(
            f'java.util.Objects.requireNonNull({count} <= 1 ? "" : (String)null, '
            f"{message}).length() == 0"
        )
    result = table.agg_by(aggregations, by=by)
    return cast(Table, result.where(guards) if guards else result)


def prepare_table(source: Source, layer: Layer) -> Table:
    """Build only the requested mark transform and assign aggregate row identities."""
    if layer.mark in ("bar", "area"):
        dimension = (
            "x" if layer.mark == "bar" and layer.channels["y"].type == "cat" else "y"
        )
        endpoint = layer.channels[dimension + "2"].column
        if endpoint in source.table.definition:
            return source.table
        value = layer.channels[dimension].column
        table = source.table.update_view(
            f.baseline_column(endpoint, layer.channels[dimension].type == "i64")
        )
        if layer.mark == "bar" and layer.options.get("barmode") in (
            "stack",
            "relative",
        ):
            position = layer.channels["y" if dimension == "x" else "x"].column
            prefix = prefix_for(source)
            sign = prefix + "sign"
            expressions = f.stack_columns(value, prefix)
            table = table.update_view(
                expressions
                if layer.options.get("barmode") == "relative"
                else expressions[:1]
            )
            groups = [position]
            if layer.options.get("barmode") == "relative":
                groups.append(sign)
            table = table.update_by(cum_sum(value), by=groups).update_view(
                f.stack_baseline(value, endpoint, prefix)
            )
        return cast(Table, table)
    if layer.mark not in ("histogram", "heatmap"):
        return source.table
    table = (
        histogram(source, layer)
        if layer.mark == "histogram"
        else heatmap(source, layer)
    )
    # Aggregated rows have their own identities, retained by the engine across ticks.
    import jpy

    __sn_ids = jpy.get_type("java.util.concurrent.atomic.AtomicLong")()
    return cast(Table, table.update(f"{source.row_id}=__sn_ids.getAndIncrement()"))
