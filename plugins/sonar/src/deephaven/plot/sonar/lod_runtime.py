"""Own a connection's lazy engine pyramid and bounded viewport table replacements."""

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import replace
import math
from typing import cast

from deephaven.table import Table
from deephaven import agg
from deephaven.table_factory import merge
from deephaven.update_graph import auto_locking_ctx

from .errors import Json, SonarError
from .lod import LodConfig, algorithm, config, with_metadata
from .lod_tables import coordinates, reduce, summary
from .sources import Resources
from .spec import Layer, Spec, to_dict
from .tables import _align, table_schema, required_schemas


class LodPyramid:
    """Share raw engine tables; retain only a small LRU of requested derived levels."""

    def __init__(
        self,
        spec: Spec,
        tables: dict[str, Table],
        configs: Mapping[int, LodConfig] | None = None,
    ) -> None:
        """Build live summaries before exporting any marks; never read raw rows in Python.

        ``configs`` reuses another pyramid's level layout, so a filtered view keeps
        the spec its client already received instead of re-deriving levels from
        the filtered data.
        """
        self.resources = Resources()
        self.raw: dict[int, Table] = {}
        self.ordered: dict[int, Table] = {}
        self.configs: dict[int, LodConfig] = {}
        self.cache: OrderedDict[
            tuple[int, int, tuple[int | float, int | float] | None],
            tuple[Table, Resources],
        ] = OrderedDict()
        self.layers = {
            layer.id: with_metadata(layer) if algorithm(layer) is not None else layer
            for layer in spec.layers
        }
        self.schema = required_schemas(
            replace(spec, layers=tuple(self.layers.values()))
        )[0]
        self.summaries: dict[int, Table] = {}
        self.groups: dict[int, Table] = {}
        with self.resources.scope.open(), auto_locking_ctx(tables["marks"]):
            for layer in spec.layers:
                raw = tables["marks"].where(f"Layer == {layer.id} && Lod == 0")
                if algorithm(layer) is not None:
                    self.groups[layer.id] = tables["keys"].where(
                        f"Kind == 0 && Layer == {layer.id}"
                    )
                    raw = coordinates(raw, layer)
                    pane = next(pane for pane in spec.panes if layer.id in pane.layers)
                    log_axes = tuple(
                        dimension
                        for dimension, name in (
                            ("x", layer.x_axis),
                            ("y", layer.y_axis),
                        )
                        if pane.axes[name].type == "log"
                        or pane.axes[name].options.get("log") is True
                    )
                    stats = summary(raw, layer, log_axes)
                    self.summaries[layer.id] = stats
                    record = list(stats.iter_dict(["Count", "Min_x", "Max_x"]))[0]
                    low, high = record["Min_x"], record["Max_x"]
                    # Spans are estimates, not coordinates; avoid oversized query-scope ints.
                    span = (
                        float(high - low) if low is not None and high is not None else 0
                    )
                    self.configs[layer.id] = (
                        configs[layer.id]
                        if configs is not None
                        else config(layer, span, int(record["Count"]))
                    )
                self.raw[layer.id] = raw
            keys_schema = table_schema(tables["keys"])
            self.keys = cast(
                Table,
                merge(
                    [tables["keys"].where("Kind != 3")]
                    + [_align(table, keys_schema) for table in self.summaries.values()]
                ),
            )
        layers = tuple(
            replace(
                layer,
                options={
                    **layer.options,
                    "lod": self.configs[layer.id].options(),
                },
            )
            if layer.id in self.configs
            else layer
            for layer in self.layers.values()
        )
        maximum = max((len(c.widths) for c in self.configs.values()), default=0)
        self.spec = to_dict(
            replace(spec, layers=layers, levels=tuple(range(maximum + 1)))
        )

    def initial(self) -> Table:
        """Open at a coarse level without transmitting or constructing the full pyramid."""
        choices: list[Json] = []
        with auto_locking_ctx(*self.raw.values()):
            for id, raw in self.raw.items():
                level = 0
                cfg = self.configs.get(id)
                if cfg is not None and raw.size > cfg.max_raw_rows:
                    record = list(self.summaries[id].iter_dict(["Min_x", "Max_x"]))[0]
                    low, high = record["Min_x"], record["Max_x"]
                    span = (
                        float(high - low) if low is not None and high is not None else 0
                    )
                    level = self._coarse_level(id, span)
                choices.append({"layer": id, "level": level})
        return self.select(choices)

    def select(self, choices: object) -> Table:
        """Validate one compound per-layer view; guard exact raw counts on the server."""
        if not isinstance(choices, list) or len(choices) != len(self.raw):
            raise SonarError("INVALID_LOD_VIEW", "Expected one choice per layer")
        parts: list[Table] = []
        seen: set[int] = set()
        with auto_locking_ctx(*self.raw.values()):
            for choice in choices:
                if not isinstance(choice, dict):
                    raise SonarError("INVALID_LOD_VIEW", "Malformed level choice")
                id, level = choice.get("layer"), choice.get("level")
                if (
                    type(id) is not int
                    or id not in self.raw
                    or id in seen
                    or type(level) is not int
                    or level < 0
                ):
                    raise SonarError(
                        "INVALID_LOD_VIEW", "Unknown or repeated layer/level"
                    )
                seen.add(id)
                cfg = self.configs.get(id)
                if level > (len(cfg.widths) if cfg else 0):
                    raise SonarError(
                        "INVALID_LOD_VIEW", "Level is outside this pyramid"
                    )
                bounds = self._range(choice.get("range"), self.layers[id])
                following = choice.get("follow", False)
                if type(following) is not bool or (
                    following and (bounds is None or cfg is None)
                ):
                    raise SonarError(
                        "INVALID_LOD_VIEW", "Following requires an LOD coordinate range"
                    )
                if following and bounds is not None:
                    parts.append(self._following(id, level, bounds))
                    continue
                connected = self.layers[id].mark in ("line", "area")
                raw = self._filter(self.raw[id], bounds, connected)
                if cfg is not None and level == 0 and raw.size > cfg.max_raw_rows:
                    record = list(self.summaries[id].iter_dict(["Min_x", "Max_x"]))[0]
                    low, high = record["Min_x"], record["Max_x"]
                    span = (
                        bounds[1] - bounds[0]
                        if bounds
                        else (high - low if low is not None and high is not None else 0)
                    )
                    level = self._coarse_level(id, float(span))
                table = self.raw[id] if level == 0 else self._level(id, level, bounds)
                if cfg is not None and level == 0 and raw.is_refreshing:
                    parts.append(self._guard_raw(id, raw, bounds))
                    continue
                parts.append(
                    _align(self._filter(table, bounds, connected), self.schema)
                )
            return cast(Table, merge(parts))

    def _coarse_level(self, id: int, span: float) -> int:
        """Target roughly 1,000 representatives across groups, not 1,000 buckets each."""
        cfg = self.configs[id]
        representatives = 4 if cfg.algorithm == "m4" else 1
        groups = max(1, self.groups[id].size)
        buckets = max(1.0, 1000 / (groups * representatives))
        return next(
            (i + 1 for i, width in enumerate(cfg.widths) if width >= span / buckets),
            len(cfg.widths),
        )

    def _following(
        self, id: int, level: int, bounds: tuple[int | float, int | float]
    ) -> Table:
        """Move bounded coverage with the engine's live edge, including latest annotations."""
        span = bounds[1] - bounds[0]
        integer = self.layers[id].channels["x"].type == "i64"
        if integer:
            span = min(int(span), 2**63 - 1)
            lower = (
                f"Max_x < {-(2**63) + 1 + span}L ? {-(2**63) + 1}L : Max_x - {span}L"
            )
        else:
            if not math.isfinite(span):
                raise SonarError("INVALID_LOD_VIEW", "Following span must be finite")
            lower = f"Max_x - {float(span)!r}"
        edge = self.summaries[id].view(["__lod_follow=true", f"__lod_lower={lower}"])
        raw = (
            self.raw[id]
            .update_view("__lod_follow=true")
            .natural_join(edge, on="__lod_follow", joins="__lod_lower")
            .where("__lod_x >= __lod_lower")
            .drop_columns(["__lod_follow", "__lod_lower"])
        )
        if self.layers[id].mark in ("line", "area"):
            raw = raw.sort(["GroupId", "__lod_x", "RowIdHi", "RowIdLo"])
        cfg = self.configs[id]
        if level == 0 and raw.size > cfg.max_raw_rows:
            level = self._coarse_level(id, float(span))
        fallback_level = level or self._coarse_level(id, float(span))
        coarse = reduce(
            raw, self.layers[id], cfg.widths[fallback_level - 1], fallback_level
        )
        if level != 0:
            return _align(coarse, self.schema)
        if raw.is_refreshing:
            return self._guard_detail(id, raw, coarse)
        return _align(raw, self.schema)

    def _guard_raw(
        self, id: int, raw: Table, bounds: tuple[int | float, int | float] | None
    ) -> Table:
        """Switch a growing raw view to M4/sum inside the engine, before client delivery."""
        record = list(self.summaries[id].iter_dict(["Min_x", "Max_x"]))[0]
        low, high = record["Min_x"], record["Max_x"]
        span = (
            bounds[1] - bounds[0]
            if bounds
            else (high - low if low is not None and high is not None else 0)
        )
        level = self._coarse_level(id, float(span))
        fallback = self._filter(
            self._level(id, level, bounds),
            bounds,
            self.layers[id].mark in ("line", "area"),
        )
        return self._guard_detail(id, raw, fallback)

    def _guard_detail(self, id: int, raw: Table, fallback: Table) -> Table:
        """Keep a live raw view within its budget using an engine-side fallback."""
        cfg = self.configs[id]
        count = raw.agg_by(agg.count_("__lod_size")).update_view("__lod_guard=true")
        parts = []
        for table, condition in (
            (raw, f"__lod_size <= {cfg.max_raw_rows}"),
            (fallback, f"__lod_size > {cfg.max_raw_rows}"),
        ):
            guarded = (
                table.update_view("__lod_guard=true")
                .natural_join(count, on="__lod_guard", joins="__lod_size")
                .where(condition)
            )
            parts.append(_align(guarded, self.schema))
        return cast(Table, merge(parts))

    @staticmethod
    def _range(value: object, layer: Layer) -> tuple[int | float, int | float] | None:
        """Parse exact internal coordinates, never accepting arbitrary filter formulas."""
        if value is None:
            return None
        if not isinstance(value, list) or len(value) != 2:
            raise SonarError("INVALID_LOD_VIEW", "Expected two range endpoints")
        low: int | float
        high: int | float
        try:
            if layer.channels["x"].type == "i64":
                low, high = (int(str(v)) for v in value)
                if min(low, high) < -(2**63) + 1 or max(low, high) >= 2**63:
                    raise ValueError("int64 range")
            else:
                low, high = (float(str(v)) for v in value)
            if not math.isfinite(low) or not math.isfinite(high) or low >= high:
                raise ValueError("range order")
        except (ValueError, OverflowError) as error:
            raise SonarError("INVALID_LOD_VIEW", "Invalid coordinate range") from error
        return low, high

    def _filter(
        self,
        table: Table,
        bounds: tuple[int | float, int | float] | None,
        connected: bool,
    ) -> Table:
        """Filter whole overlapping buckets, retaining edge representatives for continuity."""
        if bounds is None or "__lod_x" not in table.definition:
            return table
        low, high = bounds
        suffix = "L" if type(low) is int else ""
        if "__lod_start" in table.definition:
            return cast(
                Table,
                table.where(
                    f"__lod_end > {low}{suffix} && __lod_start <= {high}{suffix}"
                ),
            )
        ordered = self.ordered.get(id(table))
        if ordered is None:
            with self.resources.scope.open():
                ordered = table.sort("__lod_x")
            self.ordered[id(table)] = ordered
        inside = ordered.where(
            [f"__lod_x >= {low}{suffix}", f"__lod_x <= {high}{suffix}"]
        )
        if not connected:
            return cast(Table, inside)
        before = ordered.where(f"__lod_x < {low}{suffix}").last_by("GroupId")
        after = ordered.where(f"__lod_x > {high}{suffix}").first_by("GroupId")
        return cast(
            Table,
            merge(
                [
                    inside,
                    before.view(list(table.definition)),
                    after.view(list(table.definition)),
                ]
            ).sort(["GroupId", "__lod_x", "RowIdHi", "RowIdLo"]),
        )

    def _level(
        self, id: int, level: int, bounds: tuple[int | float, int | float] | None
    ) -> Table:
        """Cache coarse levels; build fine levels only over complete visible buckets."""
        width = self.configs[id].widths[level - 1]
        record = list(self.summaries[id].iter_dict(["Min_x", "Max_x"]))[0]
        low, high = record["Min_x"], record["Max_x"]
        span = float(high - low) if low is not None and high is not None else 0
        covered: tuple[int | float, int | float] | None = None
        if bounds is not None and span / width > 4096:
            if type(width) is int:
                covered = (
                    max(-(2**63) + 1, (int(bounds[0]) // width) * width),
                    min(2**63 - 1, (int(bounds[1]) // width + 1) * width - 1),
                )
            else:
                covered = (
                    math.floor(bounds[0] / width) * width,
                    (math.floor(bounds[1] / width) + 1) * width,
                )
        key = (id, level, covered)
        cached = self.cache.pop(key, None)
        if cached is None:
            owner = Resources()
            with owner.scope.open():
                table = reduce(
                    self._filter(
                        self.raw[id], covered, self.layers[id].mark in ("line", "area")
                    ),
                    self.layers[id],
                    width,
                    level,
                )
            cached = table, owner
        self.cache[key] = cached
        while len(self.cache) > max(4, len(self.raw)):
            _, (_, owner) = self.cache.popitem(last=False)
            owner.close()
        return cached[0]

    def close(self) -> None:
        """Release only this connection's summaries and cached derived tables."""
        for _, owner in self.cache.values():
            owner.close()
        self.cache.clear()
        self.ordered.clear()
        self.resources.close()
