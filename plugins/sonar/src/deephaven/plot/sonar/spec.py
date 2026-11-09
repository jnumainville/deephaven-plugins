"""The language-neutral Sonar v1 contract; dataclasses also drive code generation."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from importlib.resources import files
import json
import math
import re
from typing import Literal, cast

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from .errors import Json, SonarError


@dataclass(frozen=True)
class Axis:
    """Describe a named axis's scale, placement, and extensible options."""

    type: Literal["auto", "linear", "log", "time", "category"] = "auto"
    side: Literal["left", "right", "top", "bottom"] | None = None
    options: dict[str, Json] = field(default_factory=dict)


@dataclass(frozen=True)
class Channel:
    """Bind a source column and dtype to a typed transport slot."""

    column: str
    slot: str
    type: Literal["f64", "i64", "cat"]
    dtype: str


@dataclass(frozen=True)
class Layer:
    """Describe one mark's channels, trace grouping, and axis bindings."""

    id: int = field(metadata={"minimum": 0, "maximum": 2147483647})
    mark: str
    channels: dict[str, Channel]
    by: tuple[str, ...] = ()
    by_types: tuple[str, ...] = ()
    x_axis: str = "x"
    y_axis: str = "y"
    options: dict[str, Json] = field(default_factory=dict)


@dataclass(frozen=True)
class Pane:
    """Group layers within a coordinate system and its named axes."""

    id: str
    layers: tuple[int, ...]
    axes: dict[str, Axis]
    coords: str = "cartesian"
    options: dict[str, Json] = field(default_factory=dict)


@dataclass(frozen=True)
class Layout:
    """Represent a pane leaf or recursively composed, weighted layout branch."""

    kind: Literal["pane", "vstack", "hstack", "overlay"]
    pane: str | None = None
    children: tuple[Layout, ...] = ()
    weights: tuple[float, ...] = ()
    share_x: bool = False
    share_y: bool = False


@dataclass(frozen=True)
class Spec:
    """Define the versioned figure contract independently of its transport tables."""

    version: Literal[1]
    layout: Layout
    panes: tuple[Pane, ...]
    layers: tuple[Layer, ...]
    options: dict[str, Json] = field(default_factory=dict)
    levels: tuple[int, ...] = (0,)


def axis(
    *,
    type: Literal["auto", "linear", "log", "time", "category"] = "auto",
    side: Literal["left", "right", "top", "bottom"] | None = None,
    follow: bool = False,
    window: str | float | None = None,
    range_buttons: list[Json] | None = None,
    autorange: Literal["fit", "expand"] = "fit",
    calendar: str | bool | None = None,
    session_shading: bool = False,
    **options: Json,
) -> Axis:
    """Declare a named axis, with optional client-only streaming viewport controls.

    ``follow`` tracks the greatest live non-annotation coordinate. ``window``
    uses a Deephaven duration string for time axes or a numeric span otherwise;
    it never filters or retains data. ``range_buttons`` selects spans or "all".
    ``autorange="expand"`` retains historical bounds instead of shrinking.
    ``calendar`` names a registered Deephaven business calendar (or True for
    the core default). ``session_shading`` distinguishes its open sessions.
    Additional JSON options are preserved in the spec.
    """
    if follow is not False:
        options["follow"] = follow
    if window is not None:
        options["window"] = window
    if range_buttons is not None:
        options["range_buttons"] = range_buttons
    if autorange != "fit":
        options["autorange"] = autorange
    if calendar is not None:
        options["calendar"] = calendar
    if session_shading is not False:
        options["session_shading"] = session_shading
    result = Axis(type, side, options)
    definitions = cast(dict[str, Json], schema()["$defs"])
    try:
        Draft202012Validator(cast(dict[str, Json], definitions["Axis"])).validate(
            asdict(result)
        )
        json.dumps(asdict(result), allow_nan=False)
    except (ValidationError, TypeError, ValueError) as error:
        raise SonarError("INVALID_AXIS", str(error)) from error
    from .streaming import streaming_axis

    return streaming_axis(result)


def schema() -> dict[str, Json]:
    """Return a fresh copy of the shipped JSON Schema."""
    return cast(
        dict[str, Json],
        json.loads(
            files(__package__).joinpath("schema/sonar-spec.v1.json").read_text()
        ),
    )


def to_dict(spec: Spec) -> dict[str, Json]:
    """Return a detached, JSON-compatible spec."""
    return cast(dict[str, Json], json.loads(json.dumps(asdict(spec), allow_nan=False)))


def _unique(values: list[int] | list[str], what: str) -> None:
    """Reject duplicate structural identities with a contextual error."""
    if len(set(values)) != len(values):
        raise SonarError("INVALID_SPEC", f"Duplicate {what}")


def _validate_layers(spec: Spec) -> None:
    """Require one pane per layer and valid channel and axis references."""
    layer_ids = {layer.id for layer in spec.layers}
    placed = [layer for pane in spec.panes for layer in pane.layers]
    if set(placed) != layer_ids or len(placed) != len(layer_ids):
        raise SonarError("INVALID_SPEC", "Every layer must belong to exactly one pane")
    layers = {layer.id: layer for layer in spec.layers}
    for layer in spec.layers:
        _validate_channels(layer)
    for pane in spec.panes:
        for layer_id in pane.layers:
            layer = layers[layer_id]
            if layer.x_axis not in pane.axes or layer.y_axis not in pane.axes:
                raise SonarError("INVALID_SPEC", "Layer references an undeclared axis")


def _validate_channels(layer: Layer) -> None:
    """Check typed slot names, alias consistency, and grouping metadata."""
    if not layer.mark or not layer.channels or len(layer.by) != len(layer.by_types):
        raise SonarError(
            "INVALID_SPEC", "A layer needs a mark, channels and matching by types"
        )
    slots: dict[str, Channel] = {}
    prefixes = {"f64": "F", "i64": "I", "cat": "C"}
    for channel in layer.channels.values():
        if not re.fullmatch(prefixes[channel.type] + r"(0|[1-9][0-9]*)", channel.slot):
            raise SonarError(
                "INVALID_SPEC", f"Invalid {channel.type} slot {channel.slot}"
            )
        if channel.slot in slots and slots[channel.slot] != channel:
            raise SonarError(
                "INVALID_SPEC", f"Conflicting bindings for slot {channel.slot}"
            )
        slots[channel.slot] = channel


def _validate_layout_options(options: dict[str, Json]) -> None:
    """Validate fractional pane placement and shared-axis label visibility."""
    rect = options.get("rect")
    if rect is not None:
        if (
            not isinstance(rect, (list, tuple))
            or len(rect) != 4
            or any(
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                for value in rect
            )
        ):
            raise SonarError(
                "INVALID_LAYOUT", "rect requires four finite numeric fractions"
            )
        x, y, width, height = cast(list[float], rect)
        if (
            x < 0
            or y < 0
            or width <= 0
            or height <= 0
            or x + width > 1
            or y + height > 1
        ):
            raise SonarError("INVALID_LAYOUT", "rect must fit inside the figure")
    for name in ("show_x", "show_y"):
        if name in options and options[name] not in ("all", "outer"):
            raise SonarError("INVALID_LAYOUT", f"{name} requires all or outer")


def validate_references(spec: Spec) -> None:
    """Validate identities and graph references in addition to JSON shape."""
    _unique([p.id for p in spec.panes], "pane ids")
    _unique([layer.id for layer in spec.layers], "layer ids")
    _validate_layers(spec)
    for options in [spec.options, *(pane.options for pane in spec.panes)]:
        _validate_layout_options(options)
    pane_ids = {p.id for p in spec.panes}
    seen: list[str] = []

    def visit(node: Layout) -> None:
        """Validate one layout subtree and collect its pane references."""
        if node.kind == "pane":
            if node.pane not in pane_ids or node.children or node.weights:
                raise SonarError("INVALID_SPEC", "Invalid pane layout leaf")
            seen.append(node.pane)
            return
        if node.pane is not None or not node.children:
            raise SonarError(
                "INVALID_SPEC", "Layout branches require children, not a pane"
            )
        if node.weights and (
            len(node.weights) != len(node.children) or any(w <= 0 for w in node.weights)
        ):
            raise SonarError(
                "INVALID_SPEC", "Layout weights must be positive and match children"
            )
        for child in node.children:
            visit(child)

    visit(spec.layout)
    if set(seen) != pane_ids or len(seen) != len(pane_ids):
        raise SonarError(
            "INVALID_SPEC", "Every pane must occur exactly once in the layout"
        )
    if (
        not spec.levels
        or 0 not in spec.levels
        or len(set(spec.levels)) != len(spec.levels)
        or any(level < 0 or level > 2147483647 for level in spec.levels)
    ):
        raise SonarError(
            "INVALID_SPEC", "LOD levels must be unique and include level zero"
        )


def from_dict(value: dict[str, Json]) -> Spec:
    """Validate and decode v1, rejecting unknown structural fields."""
    try:
        # A JSON roundtrip rejects non-JSON values and detaches caller-owned containers.
        data = json.loads(json.dumps(value, allow_nan=False))
        Draft202012Validator(schema()).validate(data)
    except (ValidationError, TypeError, ValueError) as error:
        raise SonarError("INVALID_SPEC", str(error)) from error

    def layout(node: dict[str, Json]) -> Layout:
        """Decode a validated JSON layout subtree into frozen descriptors."""
        return Layout(
            kind=cast(Literal["pane", "vstack", "hstack", "overlay"], node["kind"]),
            pane=cast(str | None, node["pane"]),
            children=tuple(
                layout(c) for c in cast(list[dict[str, Json]], node["children"])
            ),
            weights=tuple(cast(list[float], node["weights"])),
            share_x=cast(bool, node["share_x"]),
            share_y=cast(bool, node["share_y"]),
        )

    result = Spec(
        version=1,
        layout=layout(data["layout"]),
        panes=tuple(
            Pane(
                id=p["id"],
                layers=tuple(p["layers"]),
                axes={name: Axis(**a) for name, a in p["axes"].items()},
                coords=p["coords"],
                options=p["options"],
            )
            for p in data["panes"]
        ),
        layers=tuple(
            Layer(
                id=l["id"],
                mark=l["mark"],
                channels={name: Channel(**c) for name, c in l["channels"].items()},
                by=tuple(l["by"]),
                by_types=tuple(l["by_types"]),
                x_axis=l["x_axis"],
                y_axis=l["y_axis"],
                options=l["options"],
            )
            for l in data["layers"]
        ),
        options=data["options"],
        levels=tuple(data["levels"]),
    )
    from .streaming import streaming_axis

    panes = []
    for pane in result.panes:
        axes = {}
        for name, definition in pane.axes.items():
            channels = [
                layer.channels.get(
                    dimension, layer.channels.get("high") if dimension == "y" else None
                )
                for layer in result.layers
                if layer.id in pane.layers
                for dimension in ("x", "y")
                if getattr(layer, f"{dimension}_axis") == name
            ]
            channel = next((value for value in channels if value is not None), None)
            axes[name] = streaming_axis(definition, channel.dtype if channel else "")
        panes.append(replace(pane, axes=axes))
    result = replace(result, panes=tuple(panes))
    validate_references(result)
    from .calendar import normalize_calendars

    return normalize_calendars(result)
