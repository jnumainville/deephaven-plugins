"""Annotation figures use ordinary engine rows and the same two transport tables."""

from collections.abc import Sequence

from .api import mark
from .composition import layer
from .errors import SonarError
from .figure import Figure
from .formulas import column, literal
from .interactions import Callback
from .pipeline import Option
from .sources import SourceInput, coerce_source

KINDS = {
    "hline": ("rule", ("y",)),
    "vline": ("rule", ("x",)),
    "rect": ("rect", ("x", "x2", "y", "y2")),
    "band": ("band", ("y", "y2")),
    "text": ("text", ("x", "y", "text")),
    "marker": ("scatter", ("x", "y")),
    "rule": ("rule", ()),
}


def _literal(
    kind: str,
    values: dict[str, object],
    callback: Callback | None,
    options: dict[str, Option],
) -> Figure:
    """Make one static annotation row through the standard source adapter."""
    return _table_mark(
        {name: [value] for name, value in values.items()},
        kind,
        {name: name for name in values},
        (),
        None,
        None,
        callback,
        options,
    )


def hline(
    y: object, *, on_annotation_click: Callback | None = None, **style: Option
) -> Figure:
    """Draw a horizontal reference line at a literal value; add with ``+``."""
    return _literal("hline", {"y": y}, on_annotation_click, style)


def vline(
    x: object, *, on_annotation_click: Callback | None = None, **style: Option
) -> Figure:
    """Draw a vertical reference line at a literal numeric or temporal value."""
    return _literal("vline", {"x": x}, on_annotation_click, style)


def rect(
    x: object,
    x2: object,
    y: object,
    y2: object,
    *,
    on_annotation_click: Callback | None = None,
    **style: Option,
) -> Figure:
    """Fill a data-coordinate rectangle; opacity controls its translucency."""
    return _literal(
        "rect", {"x": x, "x2": x2, "y": y, "y2": y2}, on_annotation_click, style
    )


def band(
    y: object,
    y2: object,
    *,
    on_annotation_click: Callback | None = None,
    **style: Option,
) -> Figure:
    """Fill a horizontal data interval spanning the pane's current x range."""
    return _literal("band", {"y": y, "y2": y2}, on_annotation_click, style)


def text(
    x: object,
    y: object,
    s: str,
    *,
    on_annotation_click: Callback | None = None,
    **style: Option,
) -> Figure:
    """Center literal text at a data position; ``font_size`` is in CSS pixels."""
    return _literal("text", {"x": x, "y": y, "text": s}, on_annotation_click, style)


def marker(
    x: object,
    y: object,
    symbol: str = "circle",
    *,
    on_annotation_click: Callback | None = None,
    **style: Option,
) -> Figure:
    """Place one styled point using the existing scatter symbol renderer."""
    return _literal(
        "marker", {"x": x, "y": y}, on_annotation_click, {"symbol": symbol, **style}
    )


def annotations(  # noqa: PLR0913 -- Explicit channel mappings keep this API discoverable.
    table: SourceInput,
    *,
    kind: str = "Kind",
    x: str | None = None,
    x2: str | None = None,
    y: str | None = None,
    y2: str | None = None,
    text: str | None = None,
    by: str | Sequence[str] | None = None,
    row_id: str | None = None,
    hover_data: Sequence[str] | None = None,
    on_annotation_click: Callback | None = None,
    **style: Option,
) -> Figure:
    """Map a ticking table to annotation layers without per-kind subscriptions.

    ``kind`` is a supported literal kind or a string column containing kinds.
    Mixed-kind tables must map the union of their required channels; irrelevant
    values may be null. All supported kinds remain wired for future rows.
    Click payloads contain the exact row identity and mapped/hover values.
    """
    source = coerce_source(table, by, row_id=row_id)
    mapping = {
        name: value
        for name, value in (("x", x), ("x2", x2), ("y", y), ("y2", y2), ("text", text))
        if value is not None
    }
    if kind in KINDS:
        return _table_mark(
            source.table,
            kind,
            mapping,
            source.by,
            source.row_id,
            hover_data,
            on_annotation_click,
            style,
        )
    if kind not in source.table.definition:
        raise SonarError("INVALID_ANNOTATION", f"Unknown kind or kind column: {kind}")
    if str(source.table.definition[kind].data_type.j_name) != "java.lang.String":
        raise SonarError(
            "INVALID_ANNOTATION", "Annotation kind column must be a string"
        )
    kinds = [
        name
        for name, (_, required) in KINDS.items()
        if all(channel in mapping for channel in required)
        and (name != "rule" or "x" in mapping or "y" in mapping)
    ]
    if not kinds:
        raise SonarError(
            "MISSING_CHANNEL", "No annotation kind has its required channels"
        )
    checked = "__sn_annotation_kind"
    while checked in source.table.definition:
        checked += "_"
    valid = " || ".join(f"{literal(name)}.equals({column(kind)})" for name in kinds)
    guarded = source.table.update(
        f"{checked}=java.util.Objects.requireNonNull("
        f"{valid} ? {column(kind)} : (String)null, "
        f"{literal('INVALID_ANNOTATION: unsupported kind or missing channel mapping')})"
    )
    return layer(
        *[
            _table_mark(
                guarded.where(f"{checked} == {literal(name)}"),
                name,
                mapping,
                source.by,
                source.row_id,
                hover_data,
                on_annotation_click,
                style,
            )
            for name in kinds
        ]
    )


def _table_mark(  # noqa: PLR0913 -- One explicit boundary forwards standard mark arguments.
    table: SourceInput,
    kind: str,
    mapping: dict[str, str],
    by: Sequence[str],
    row_id: str | None,
    hover_data: Sequence[str] | None,
    callback: Callback | None,
    style: dict[str, Option],
) -> Figure:
    """Select each kind's channels while keeping source identities and callbacks."""
    mark_kind, required = KINDS[kind]
    channels = (
        {name: mapping[name] for name in required if name in mapping}
        if kind != "rule"
        else {name: value for name, value in mapping.items() if name != "text"}
    )
    return mark(
        table,
        mark_kind,
        by=by,
        columns=None,
        row_id=row_id,
        axes=None,
        channels=channels,
        hover_data=hover_data,
        filter_by=None,
        required_filter_by=None,
        on_click=None,
        on_hover=None,
        on_unhover=None,
        on_legend_click=None,
        on_legend_double_click=None,
        on_double_click=None,
        on_select=None,
        on_deselect=None,
        on_relayout=None,
        on_annotation_click=callback,
        **{"annotation": True, "show_legend": False, **style},
    )
