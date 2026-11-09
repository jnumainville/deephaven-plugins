"""Immutable figure values with lazy, explicitly owned table exports."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import replace
from threading import RLock
from typing import cast

from deephaven.table import Table
from deephaven.table_factory import merge
from deephaven.update_graph import auto_locking_ctx

from .errors import Json, SonarError
from .pipeline import Option, resolve_channels, resolve_axis
from .sources import Binding, Imported, Resources, Source
from .spec import Axis, Layer, Spec, from_dict, to_dict
from .tables import _align, build_tables, required_schemas, table_schema
from .styling import normalize_styles
from .style_channels import STYLE_CHANNELS
from .group_style_options import group_metadata, normalize_group_options
from .interactions import Handlers, validate_options
from .calendar import calendar_signature

Selector = int | str | Callable[[Layer], bool] | None


def _matches(layer: Layer, index: int, selector: Selector) -> bool:
    """Match an update selector against a layer's position, mark, or predicate."""
    if callable(selector):
        return selector(layer)
    return selector is None or selector == index or selector == layer.mark


class Figure:
    """A versioned spec and shared sources; operations return new figures.

    The ``spec`` assignment escape hatch is the sole mutating construction API.
    ``close`` releases only this value's exports, not shared sources or other figures.
    """

    def __init__(
        self,
        spec: Spec,
        bindings: Mapping[int, Binding],
        handlers: Mapping[int, Handlers] | None = None,
    ) -> None:
        """Validate and detach the spec while retaining shared source bindings."""
        self._spec = from_dict(to_dict(spec))
        self._bindings = dict(bindings)
        self._validate_calendar_bindings(self._spec)
        validate_options(self._spec.options)
        for layer in self._spec.layers:
            validate_options(layer.options)
        self._handlers = dict(handlers or {})
        self._resources = Resources()
        self._tables: dict[str, Table] | None = None
        self._closed = False
        self._lock = RLock()

    @property
    def spec(self) -> dict[str, Json]:
        """A detached JSON spec. Assign a validated replacement explicitly."""
        return to_dict(self._spec)

    @spec.setter
    def spec(self, value: dict[str, Json]) -> None:
        """Replace the spec after validating it against available source bindings."""
        replacement = from_dict(value)
        self._validate_calendar_bindings(replacement)
        validate_options(replacement.options)
        for layer in replacement.layers:
            validate_options(layer.options)
        if not {l.id for l in replacement.layers}.issubset(self._bindings):
            raise SonarError(
                "INVALID_SPEC", "Replacement spec references unavailable layers"
            )
        with self._lock:
            self._ensure_open()
            self._spec = replacement
            self._tables = None

    def _validate_calendar_bindings(self, spec: Spec) -> None:
        """Require original sources when a calendar projection changes."""
        for layer in spec.layers:
            binding = self._bindings.get(layer.id)
            if isinstance(binding, Imported):
                binding.validate_calendar(calendar_signature(spec, layer))

    def _ensure_open(self) -> None:
        """Reject operations after this figure's resources have been released."""
        if self._closed:
            raise SonarError("FIGURE_CLOSED", "This figure has been closed")

    @property
    def tables(self) -> dict[str, Table]:
        """Return exactly marks and keys, materializing once on first access."""
        with self._lock:
            self._ensure_open()
            if self._tables is None:
                with self._resources.scope.open():
                    self._tables = self._materialize()
            return dict(self._tables)

    def _materialize(self) -> dict[str, Table]:
        """Merge source-backed and imported layers into the two-table boundary."""
        sources = {i: b for i, b in self._bindings.items() if isinstance(b, Source)}
        active = {l.id for l in self._spec.layers}
        sources = {i: s for i, s in sources.items() if i in active}
        parts: list[dict[str, Table]] = []
        if sources:
            subset = replace(
                self._spec,
                layers=tuple(l for l in self._spec.layers if l.id in sources),
            )
            parts.append(build_tables(subset, sources))
        for layer in self._spec.layers:
            binding = self._bindings[layer.id]
            if isinstance(binding, Imported):
                part = {
                    name: table.where(f"Layer == {binding.layer}").update_view(
                        f"Layer={layer.id}"
                    )
                    for name, table in binding.tables.items()
                }
                parts.append(part)
        schemas = dict(zip(("marks", "keys"), required_schemas(self._spec)))
        with auto_locking_ctx(*(table for part in parts for table in part.values())):
            return {
                name: cast(Table, merge([_align(part[name], schema) for part in parts]))
                for name, schema in schemas.items()
            }

    def close(self) -> None:
        """Idempotently release this value's exports and source references."""
        with self._lock:
            if not self._closed:
                self._resources.close()
                self._tables = None
                self._bindings.clear()
                self._handlers.clear()
                self._closed = True

    def __enter__(self) -> Figure:
        """Enter a context that owns this figure's lifetime."""
        self._ensure_open()
        return self

    def __exit__(self, *_: object) -> None:
        """Release this figure when its owning context exits."""
        self.close()

    def __add__(self, other: Figure) -> Figure:
        """Overlay another figure using recursive composition."""
        from .composition import layer

        return layer(self, other)

    def __truediv__(self, other: Figure) -> Figure:
        """Stack another figure below this one."""
        from .composition import stack

        return stack(self, other)

    def __or__(self, other: Figure) -> Figure:
        """Place another figure beside this one."""
        from .composition import beside

        return beside(self, other)

    def update(
        self,
        *,
        axes: Mapping[str, Axis | dict[str, Json]] | None = None,
        **patch: Option,
    ) -> Figure:
        """Patch figure options or axes; dotted and x_axis_* keys are accepted."""
        self._ensure_open()
        result = self._declare_axes(axes) if axes is not None else self
        properties = dict(self._spec.options)
        for key, value in patch.items():
            if key in ("calendar", "session_shading"):
                result = result._update_direction("x", {key: cast(Json, value)})
            elif key in ("x_axis", "y_axis"):
                result = result._update_direction(key[0], value)
            elif key.startswith(("x_axis_", "y_axis_", "x_axis.", "y_axis.")):
                direction = key[0]
                result = result._update_direction(
                    direction, {key[7:]: cast(Json, value)}
                )
            else:
                if isinstance(value, (Axis, Table)):
                    raise SonarError("INVALID_OPTION", f"{key} does not accept an Axis")
                properties[key] = value
        return Figure(
            replace(result._spec, options=properties), result._bindings, self._handlers
        )

    def _declare_axes(self, values: Mapping[str, Option]) -> Figure:
        """Declare or replace named axes in every pane without mutating this figure."""
        panes = []
        for pane in self._spec.panes:
            axes = dict(pane.axes)
            for name, definition in values.items():
                _, axes[name] = resolve_axis(definition, name)
            panes.append(replace(pane, axes=axes))
        return Figure(
            replace(self._spec, panes=tuple(panes)), self._bindings, self._handlers
        )

    def _update_direction(self, direction: str, value: Option) -> Figure:
        """Apply an x/y shorthand patch to all referenced axes in that direction."""
        names = {getattr(l, f"{direction}_axis") for l in self._spec.layers}
        if isinstance(value, dict):
            result = self
            for name in names:
                result = result.update_axes(name, **value)
            return result
        if isinstance(value, Axis):
            return self._declare_axes(
                {
                    name: cast(
                        Json,
                        {
                            "type": value.type,
                            "side": value.side,
                            **value.options,
                        },
                    )
                    for name in names
                }
            )
        raise SonarError("INVALID_AXIS", "Figure axis updates require a dict or Axis")

    def update_axes(self, selector: str | None = None, **patch: Json) -> Figure:
        """Update axes by name, or every axis when selector is omitted."""
        self._ensure_open()
        panes = []
        for pane in self._spec.panes:
            axes = dict(pane.axes)
            for name, current in axes.items():
                if selector is None or selector == name:
                    definition: dict[str, Json] = {
                        "type": current.type,
                        "side": current.side,
                        **current.options,
                    }
                    definition.update(patch)
                    _, axes[name] = resolve_axis(definition, name)
            panes.append(replace(pane, axes=axes))
        return Figure(
            replace(self._spec, panes=tuple(panes)), self._bindings, self._handlers
        )

    def update_panes(self, selector: str | int | None = None, **patch: Json) -> Figure:
        """Update pane metadata by id/index, or every pane."""
        self._ensure_open()
        panes = []
        for i, pane in enumerate(self._spec.panes):
            if selector is None or selector == i or selector == pane.id:
                options = {**pane.options, **patch}
                coords = options.pop("coords", pane.coords)
                if not isinstance(coords, str):
                    raise SonarError("INVALID_OPTION", "coords must be a string")
                pane = replace(pane, coords=coords, options=options)
            panes.append(pane)
        return Figure(
            replace(self._spec, panes=tuple(panes)), self._bindings, self._handlers
        )

    def update_layers(
        self, selector: Selector = None, *, kind: str | None = None, **patch: Option
    ) -> Figure:
        """Update matching layers. A source-column value rewires a channel."""
        self._ensure_open()
        bindings = dict(self._bindings)
        layers = []
        for i, layer in enumerate(self._spec.layers):
            if _matches(layer, i, selector) and (kind is None or layer.mark == kind):
                layer, bindings[layer.id] = self._patch_layer(layer, patch)
            layers.append(layer)
        return Figure(
            replace(self._spec, layers=tuple(layers)), bindings, self._handlers
        )

    def update_groups(self, where: str, **style: Json) -> Figure:
        """Append an engine-evaluated group rule; later rules override earlier rules."""
        self._ensure_open()
        if not isinstance(where, str) or not where:
            raise SonarError("INVALID_STYLE", "where must be a Deephaven formula")
        layers = []
        for layer in self._spec.layers:
            if not isinstance(self._bindings[layer.id], Source):
                raise SonarError(
                    "SOURCE_UNAVAILABLE", "Group rules require the original source"
                )
            rules = layer.options.get("group_rules", [])
            if not isinstance(rules, list):
                raise SonarError("INVALID_STYLE", "group_rules must be a list")
            rule: Json = {"where": where, "style": dict(style)}
            options: dict[str, Json] = {
                **layer.options,
                "style_keys": True,
                "group_rules": [*rules, rule],
            }
            binding = self._bindings[layer.id]
            assert isinstance(binding, Source)
            options.update(group_metadata(binding, options))
            layers.append(replace(layer, options=options))
        return Figure(
            replace(self._spec, layers=tuple(layers)), self._bindings, self._handlers
        )

    def _patch_layer(
        self, layer: Layer, patch: Mapping[str, Option]
    ) -> tuple[Layer, Binding]:
        """Rewire source channels or patch metadata on one immutable layer."""
        binding = self._bindings[layer.id]
        columns = {
            name: c.column
            for name, c in layer.channels.items()
            if not name.startswith("wall:")
            and (
                not isinstance(binding, Source) or c.column in binding.table.definition
            )
        }
        options = dict(layer.options)
        if isinstance(binding, Source):
            binding, columns, normalized = normalize_styles(binding, columns, patch)
            patch = normalized
        for name, value in patch.items():
            style_option = name in ("style_map", "by_style") or any(
                name.startswith(channel + "_") for channel in STYLE_CHANNELS
            )
            is_column = (
                not style_option
                and isinstance(value, str)
                and (
                    name in columns
                    or isinstance(binding, Source)
                    and value in binding.table.definition
                )
            )
            if name in ("x_axis", "y_axis"):
                if not isinstance(value, str):
                    raise SonarError(
                        "INVALID_AXIS", "Layer axis bindings must be names"
                    )
                layer = (
                    replace(layer, x_axis=value)
                    if name == "x_axis"
                    else replace(layer, y_axis=value)
                )
            elif is_column:
                if not isinstance(binding, Source):
                    raise SonarError(
                        "SOURCE_UNAVAILABLE",
                        "Imported specs cannot rewire source channels",
                    )
                columns[name] = cast(str, value)
            elif isinstance(value, (Axis, Table)):
                raise SonarError(
                    "INVALID_OPTION", "Use update_axes to change axis definitions"
                )
            else:
                options[name] = value
        channels = (
            resolve_channels(binding, layer.mark, columns, options).layer.channels
            if isinstance(binding, Source)
            else layer.channels
        )
        options.update(normalize_group_options(options))
        if isinstance(binding, Source):
            options.pop("style_keys", None)
            options.pop("style_key_channels", None)
            options.update(group_metadata(binding, options))
        return replace(layer, channels=channels, options=options), binding


def from_spec(spec: dict[str, Json], tables: Mapping[str, Table]) -> Figure:
    """Load a validated language-neutral spec plus exactly two transport tables."""
    parsed = from_dict(spec)
    if set(tables) != {"marks", "keys"}:
        raise SonarError("INVALID_TABLE_SCHEMA", "Expected exactly marks and keys")
    resources = Resources()
    for name, expected in zip(("marks", "keys"), required_schemas(parsed)):
        actual = table_schema(tables[name])
        mismatches = [c for c, t in expected.items() if actual.get(c) != t]
        if mismatches:
            raise SonarError(
                "INVALID_TABLE_SCHEMA", f"{name}: wrong/missing columns {mismatches}"
            )
        resources.scope.manage(tables[name])
    return Figure(
        parsed,
        {
            l.id: Imported(dict(tables), l.id, resources, calendar_signature(parsed, l))
            for l in parsed.layers
        },
    )
