"""Public generic constructor, shared by every generated shortcut."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from deephaven.table import Table

from .charts import CHARTS
from .errors import Json, SonarError
from .figure import Figure
from .pipeline import Option, emit_spec, resolve_channels
from .sources import SourceInput, coerce_source
from .spec import Axis
from .styling import normalize_styles
from .style_channels import STYLE_CHANNELS
from .group_style_options import group_metadata
from .interactions import Callback, Handlers, validate_options
from .filtering import normalize_filter_option


def mark(  # noqa: PLR0913 -- Explicit interaction callbacks stay typed and discoverable.
    table: SourceInput,
    kind: str,
    by: str | Sequence[str] | None = None,
    *,
    channels: Mapping[str, str] | None = None,
    columns: Sequence[str] | None = None,
    row_id: str | None = None,
    axes: Mapping[str, Axis | dict[str, Json]] | None = None,
    hover_data: Sequence[str] | None = None,
    filter_by: str | Sequence[str] | bool | None = None,
    required_filter_by: str | Sequence[str] | bool | None = None,
    on_click: Callback | None = None,
    on_hover: Callback | None = None,
    on_unhover: Callback | None = None,
    on_legend_click: Callback | None = None,
    on_legend_double_click: Callback | None = None,
    on_double_click: Callback | None = None,
    on_select: Callback | None = None,
    on_deselect: Callback | None = None,
    on_relayout: Callback | None = None,
    on_annotation_click: Callback | None = None,
    **options: Option,
) -> Figure:
    """Create any mark kind with arbitrary column channels.

    Use ``channels={"x": "Ts", "y": "Value"}`` for unambiguous channel names.
    In shorthand, keyword values matching source columns become channels.
    Other JSON options are metadata for later renderer/features.
    ``filter_by`` and ``required_filter_by`` name source columns that dashboard
    input filters, linker links and ``sn.view`` may filter; ``True`` selects the
    ``by``/partition columns. Required columns show no data until filtered.
    """
    source = coerce_source(table, by, columns=columns, row_id=row_id)
    filter_options = {
        name: normalize_filter_option(
            name, value, source.by, list(source.table.definition)
        )
        for name, value in (
            ("filter_by", filter_by),
            ("required_filter_by", required_filter_by),
        )
    }
    if kind == "histogram" and source.table.size == 0 and options.get("range") is None:
        raise SonarError("HISTOGRAM_RANGE_EMPTY", "An empty histogram requires range=")
    mapping = dict(channels or {})
    if hover_data is not None:
        if isinstance(hover_data, str) or any(
            not isinstance(c, str) for c in hover_data
        ):
            raise SonarError(
                "INVALID_OPTION", "hover_data must be a sequence of column names"
            )
        mapping.update({f"hover:{column}": column for column in hover_data})
    handlers = Handlers.capture(
        {
            "on_click": on_click,
            "on_hover": on_hover,
            "on_unhover": on_unhover,
            "on_legend_click": on_legend_click,
            "on_legend_double_click": on_legend_double_click,
            "on_double_click": on_double_click,
            "on_select": on_select,
            "on_deselect": on_deselect,
            "on_relayout": on_relayout,
            "on_annotation_click": on_annotation_click,
        }
    )
    properties: dict[str, Option] = {
        name: list(columns) for name, columns in filter_options.items() if columns
    }
    if handlers.callbacks:
        properties["events"] = list(handlers.callbacks)
    chart = CHARTS.get(kind)
    if chart is not None:
        properties["downsample"] = chart.downsample
    style_options = {
        name: value
        for name, value in options.items()
        if name in ("style_map", "by_style")
        or name in STYLE_CHANNELS
        or any(name.startswith(c + "_") for c in STYLE_CHANNELS)
    }
    source, mapping, styles = normalize_styles(source, mapping, style_options)
    styles.update(group_metadata(source, styles))
    properties.update(styles)
    for name, value in options.items():
        if name in style_options:
            continue
        if (
            isinstance(value, str)
            and value in source.table.definition
            and name
            not in (
                "title",
                "x_axis",
                "y_axis",
                "coords",
                "class_name",
                "hover",
                "hover_template",
                "hover_anchor",
                "hover_side",
                "crosshair",
                "link",
                "fill_gradient_direction",
                "legend",
                "render_on",
                "rect",
                "show_x",
                "show_y",
            )
        ):
            mapping[name] = value
        else:
            properties[name] = value
    resolved = resolve_channels(source, kind, mapping, properties)
    validate_options(resolved.layer.options)
    spec = emit_spec(resolved)
    figure = Figure(spec, {0: source}, {0: handlers})
    figure_options = {
        key: value
        for key, value in properties.items()
        if key
        in (
            "title",
            "height",
            "width",
            "link",
            "legend",
            "interactive",
            "class_name",
            "class_names",
            "hover",
            "crosshair",
            "tooltip",
            "last_value_labels",
            "legend_stats",
            "legend_highlight",
            "legend_search",
            "performance_hud",
            "style_persistent",
            "legend_dim_opacity",
            "hover_template",
            "hover_anchor",
            "hover_side",
            "toolbar",
            "context_menu",
            "max_fps",
            "render_on",
            "rect",
            "show_x",
            "show_y",
        )
        and not isinstance(value, (Axis, Table))
    }
    return (
        figure.update(axes=axes, **figure_options) if figure_options or axes else figure
    )
