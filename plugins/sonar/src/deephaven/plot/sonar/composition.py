"""Recursive composition; no fixed grid, depth, pane or axis limits."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Literal

from .errors import SonarError
from .figure import Figure
from .sources import Binding
from .spec import Axis, Layer, Layout, Pane, Spec
from .interactions import Handlers


@dataclass(frozen=True)
class Node:
    """Carry layout descriptors and source bindings while composing figures."""

    layout: Layout
    pane: Pane | None = None
    layers: tuple[tuple[Layer, Binding], ...] = ()
    children: tuple[Node, ...] = ()


def _tree(figure: Figure, layout: Layout) -> Node:
    """Attach pane descriptors and source bindings to a layout subtree."""
    if layout.kind == "pane":
        pane = next(p for p in figure._spec.panes if p.id == layout.pane)
        options = dict(pane.options)
        for name in ("rect", "show_x", "show_y"):
            if name in figure._spec.options:
                options.setdefault(name, figure._spec.options[name])
        pane = replace(pane, options=options)
        layers = {l.id: l for l in figure._spec.layers}
        return Node(
            layout, pane, tuple((layers[i], figure._bindings[i]) for i in pane.layers)
        )
    return Node(layout, children=tuple(_tree(figure, c) for c in layout.children))


def _axes(left: dict[str, Axis], right: dict[str, Axis]) -> dict[str, Axis]:
    """Merge shared axes while rejecting incompatible inferred scale types."""
    result = dict(right)
    for name, axis in left.items():
        other = result.get(name)
        if (
            other
            and axis.type != "auto"
            and other.type != "auto"
            and axis.type != other.type
        ):
            raise SonarError(
                "AXIS_TYPE_MISMATCH",
                f"Axis {name!r} mixes {axis.type} and {other.type}; name another axis",
            )
        result[name] = (
            replace(axis, type=other.type) if other and axis.type == "auto" else axis
        )
    return result


def _overlay(a: Node, b: Node) -> Node:
    """Overlay compatible panes, broadcast leaves, or superimpose whole trees."""
    if (
        a.pane is not None
        and b.pane is not None
        and a.pane.coords == b.pane.coords
        and a.pane.options.get("rect") == b.pane.options.get("rect")
    ):
        pane = replace(a.pane, axes=_axes(a.pane.axes, b.pane.axes))
        return Node(a.layout, pane, a.layers + b.layers)
    if a.pane is not None and b.pane is None and b.layout.kind != "overlay":
        return replace(b, children=tuple(_overlay(a, child) for child in b.children))
    if b.pane is not None and a.pane is None and a.layout.kind != "overlay":
        return replace(a, children=tuple(_overlay(child, b) for child in a.children))
    if (
        a.pane is None
        and b.pane is None
        and a.layout.kind == b.layout.kind
        and len(a.children) == len(b.children)
    ):
        return replace(
            a, children=tuple(_overlay(x, y) for x, y in zip(a.children, b.children))
        )
    return Node(Layout("overlay"), children=(a, b))


def _emit(tree: Node, figures: Sequence[Figure]) -> Figure:
    """Flatten composition descriptors, remapping colliding pane and layer IDs."""
    panes: list[Pane] = []
    layers: list[Layer] = []
    bindings: dict[int, Binding] = {}
    handlers: dict[int, Handlers] = {}
    next_id = max(l.id for fig in figures for l in fig._spec.layers) + 1

    def visit(node: Node) -> Layout:
        """Emit one subtree with unique identities and shared source bindings."""
        nonlocal next_id
        if node.pane is None:
            return replace(node.layout, children=tuple(visit(c) for c in node.children))
        ids = []
        for layer, binding in node.layers:
            layer_id = layer.id
            if layer_id in bindings:
                layer_id = next_id
                next_id += 1
            layers.append(replace(layer, id=layer_id))
            bindings[layer_id] = binding
            owner = next(
                (fig for fig in figures if fig._bindings.get(layer.id) is binding), None
            )
            if owner is not None and layer.id in owner._handlers:
                handlers[layer_id] = owner._handlers[layer.id]
            ids.append(layer_id)
        pane_id = f"p{len(panes)}"
        panes.append(replace(node.pane, id=pane_id, layers=tuple(ids)))
        return Layout("pane", pane=pane_id)

    layout = visit(tree)
    levels = tuple(
        dict.fromkeys(level for fig in figures for level in fig._spec.levels)
    )
    return Figure(
        Spec(
            1,
            layout,
            tuple(panes),
            tuple(layers),
            {
                name: value
                for name, value in figures[0]._spec.options.items()
                if name not in ("rect", "show_x", "show_y")
            },
            levels,
        ),
        bindings,
        handlers,
    )


def _require(figures: Sequence[Figure]) -> None:
    """Require at least one open Sonar figure before composition."""
    if not figures:
        raise SonarError(
            "INVALID_COMPOSITION", "Composition requires at least one figure"
        )
    for fig in figures:
        if not isinstance(fig, Figure):
            raise TypeError("Only Sonar figures can be composed")
        fig._ensure_open()


def layer(*figures: Figure) -> Figure:
    """Overlay panes, broadcast over compatible trees, or superimpose trees."""
    _require(figures)
    tree = _tree(figures[0], figures[0]._spec.layout)
    for fig in figures[1:]:
        tree = _overlay(tree, _tree(fig, fig._spec.layout))
    return _emit(tree, figures)


def _arrange(
    figures: Sequence[Figure],
    kind: Literal["vstack", "hstack"],
    weights: Sequence[float] | None,
    share: bool,
) -> Figure:
    """Build a weighted horizontal or vertical branch without flattening children."""
    _require(figures)
    dimension = "height" if kind == "vstack" else "width"
    values = (
        tuple(weights)
        if weights is not None
        else tuple(_weight(fig, dimension) for fig in figures)
    )
    layout = Layout(
        kind,
        weights=values,
        share_x=share if kind == "vstack" else False,
        share_y=share if kind == "hstack" else False,
    )
    return _emit(
        Node(layout, children=tuple(_tree(f, f._spec.layout) for f in figures)), figures
    )


def _weight(figure: Figure, dimension: str) -> float:
    """Read a figure dimension as its default composition weight."""
    value = figure._spec.options.get(dimension, 1)
    if not isinstance(value, (int, float)):
        raise SonarError(
            "INVALID_COMPOSITION", f"{dimension} must be a positive number"
        )
    return float(value)


def stack(
    *figures: Figure, heights: Sequence[float] | None = None, share_x: bool = True
) -> Figure:
    """Stack arbitrary figures vertically."""
    return _arrange(figures, "vstack", heights, share_x)


def beside(
    *figures: Figure, widths: Sequence[float] | None = None, share_y: bool = False
) -> Figure:
    """Place arbitrary figures horizontally."""
    return _arrange(figures, "hstack", widths, share_y)
