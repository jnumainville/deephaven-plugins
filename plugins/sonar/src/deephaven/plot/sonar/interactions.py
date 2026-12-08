"""Validate interaction options and create only requested engine statistics."""

from __future__ import annotations

from collections.abc import Mapping, Callable
from dataclasses import dataclass
import math
import re

from deephaven import agg
from deephaven.execution_context import ExecutionContext, get_exec_ctx
from deephaven.table import Table

from .errors import Json, SonarError
from .linking import validate_link
from .spec import Layer

Callback = Callable[[dict[str, Json] | None], object]
EVENTS = (
    "on_click",
    "on_hover",
    "on_unhover",
    "on_legend_click",
    "on_legend_double_click",
    "on_double_click",
    "on_select",
    "on_deselect",
    "on_relayout",
    "on_annotation_click",
)
STATS = ("last", "min", "max", "avg", "sum", "count")


@dataclass(frozen=True)
class Handlers:
    """Retain callbacks outside JSON in the creator's execution context."""

    callbacks: Mapping[str, Callback]
    context: ExecutionContext

    @classmethod
    def capture(cls, callbacks: Mapping[str, Callback | None]) -> Handlers:
        """Capture only explicitly supplied supported callbacks."""
        selected = {
            name: callback
            for name, callback in callbacks.items()
            if callback is not None
        }
        if any(not callable(callback) for callback in selected.values()):
            raise SonarError("INVALID_OPTION", "Event handlers must be callable")
        return cls(selected, get_exec_ctx())

    def dispatch(self, name: str, payload: dict[str, Json] | None) -> bool:
        """Execute one callback; a literal False cancels a legend default action."""
        callback = self.callbacks.get(name)
        if callback is None:
            return True
        with self.context:
            return callback(payload) is not False


def validate_options(options: Mapping[str, Json]) -> None:
    """Reject malformed implemented options instead of silently disabling features."""
    for name in (
        "tooltip",
        "last_value_labels",
        "legend_highlight",
        "legend_search",
        "performance_hud",
        "style_persistent",
        "toolbar",
        "context_menu",
    ):
        if name in options and not isinstance(options[name], bool):
            raise SonarError("INVALID_OPTION", f"{name} must be a boolean")
    opacity = options.get("legend_dim_opacity", 0.3)
    if (
        isinstance(opacity, bool)
        or not isinstance(opacity, (int, float))
        or not 0 <= opacity <= 1
    ):
        raise SonarError("INVALID_OPTION", "legend_dim_opacity must be between 0 and 1")
    for name, allowed in (
        ("crosshair", (False, True, "all")),
        ("hover", (False, "closest", "x", "x_unified")),
        ("hover_anchor", ("data", "pointer", "pane")),
        ("hover_side", ("left", "right", "top", "bottom")),
        ("interactive", ("full", "view", "static")),
        ("legend", (False, "right", "left", "top", "bottom", "inside", "per_pane")),
    ):
        if name in options and (
            options[name] not in allowed
            or (name == "crosshair" and not isinstance(options[name], (bool, str)))
        ):
            raise SonarError("INVALID_OPTION", f"Invalid {name}: {options[name]}")
    stats = options.get("legend_stats", [])
    if (
        not isinstance(stats, list)
        or any(s not in STATS for s in stats)
        or len(stats) != len(set(stats))
    ):
        raise SonarError(
            "INVALID_OPTION", "legend_stats must be unique supported statistic names"
        )
    validate_link(options.get("link"))
    if "hover_template" in options and not isinstance(options["hover_template"], str):
        raise SonarError("INVALID_OPTION", "hover_template must be a string")
    fps = options.get("max_fps")
    if "max_fps" in options and (
        isinstance(fps, bool)
        or not isinstance(fps, (int, float))
        or not math.isfinite(fps)
        or fps <= 0
    ):
        raise SonarError("INVALID_OPTION", "max_fps must be a positive finite number")
    cadence = options.get("render_on", "tick")
    if cadence != "tick" and (
        not isinstance(cadence, str)
        or re.fullmatch(r"interval:[1-9]\d*ms", cadence) is None
        or int(cadence[9:-2]) > 2147483647
    ):
        raise SonarError(
            "INVALID_OPTION", "render_on must be tick or interval:<positive integer>ms"
        )


def requested_stats(layer: Layer, figure: Mapping[str, Json]) -> tuple[str, ...]:
    """Union per-layer/global statistics with the last-value label requirement."""
    names = figure.get("legend_stats", layer.options.get("legend_stats", []))
    result = list(names) if isinstance(names, list) else []
    if figure.get("last_value_labels", layer.options.get("last_value_labels", False)):
        result.append("last")
    return tuple(dict.fromkeys(str(name) for name in result))


def group_stats(
    table: Table, by: list[str], value: str | None, names: tuple[str, ...]
) -> Table:
    """Aggregate only enabled statistics inside the engine, never in Python listeners."""
    aggregations = []
    for name in names:
        if name == "count":
            aggregations.append(agg.count_("Stat_count"))
        elif value is None:
            raise SonarError("INVALID_OPTION", f"{name} requires a y/value channel")
        else:
            factory = {
                "last": agg.last,
                "min": agg.min_,
                "max": agg.max_,
                "avg": agg.avg,
                "sum": agg.sum_,
            }[name]
            aggregations.append(factory(f"Stat_{name}={value}"))
    result = table.agg_by(aggregations, by=by)
    return result.update_view(
        [
            f"Stat_{name}=isNull(Stat_{name}) ? (String)null"
            f" : java.lang.String.valueOf(Stat_{name})"
            for name in names
        ]
    )
