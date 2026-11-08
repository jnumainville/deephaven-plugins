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


def mark(
    table: SourceInput,
    kind: str,
    by: str | Sequence[str] | None = None,
    *,
    channels: Mapping[str, str] | None = None,
    columns: Sequence[str] | None = None,
    row_id: str | None = None,
    axes: Mapping[str, Axis | dict[str, Json]] | None = None,
    **options: Option,
) -> Figure:
    """Create any mark kind with arbitrary column channels.

    Use ``channels={"x": "Ts", "y": "Value"}`` for unambiguous channel names.
    In shorthand, keyword values matching source columns become channels.
    Other JSON options are metadata for later renderer/features.
    """
    source = coerce_source(table, by, columns=columns, row_id=row_id)
    if kind == "histogram" and source.table.size == 0 and options.get("range") is None:
        raise SonarError("HISTOGRAM_RANGE_EMPTY", "An empty histogram requires range=")
    mapping = dict(channels or {})
    properties: dict[str, Option] = {}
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
            )
        ):
            mapping[name] = value
        else:
            properties[name] = value
    resolved = resolve_channels(source, kind, mapping, properties)
    spec = emit_spec(resolved)
    figure = Figure(spec, {0: source})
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
        )
        and not isinstance(value, (Axis, Table))
    }
    return (
        figure.update(axes=axes, **figure_options) if figure_options or axes else figure
    )
