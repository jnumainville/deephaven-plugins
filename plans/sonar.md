# Sonar: GPU plotting plugin

A WebGPU chart plugin fed by two ticking Deephaven tables per figure. Layers, groups, categories, annotations, levels, selections and drawings are rows in those tables; the server builds a figure once and everything after that is a table delta.

Tiers used in `## Stack` and `## Done when`:

| Tag | Meaning                                                                                                       |
| --- | ------------------------------------------------------------------------------------------------------------- |
| M   | MVP. Replaces `deephaven.plot.express` for cartesian finance/telemetry use.                                   |
| A   | Advanced. Feature parity with plotly, vega, d3, echarts, matplotlib, TradingView, Grafana, Observable Plot.   |
| P   | Performance. Above and beyond within Sonar's plotting path; does not replace the JS API, transport or engine internals. May not ship. |

## Ownership boundary

Sonar owns responsible data setup through existing supported Deephaven APIs,
then the plotting path: validation, exact identities, arena/index storage,
layout, styles, interaction, CPU/GPU synchronization and rendering. Source
coercion, engine-side chart transforms, downsampling/LOD, column selection,
bounded subscriptions, batching and resource cleanup remain in scope.

Sonar does not own the underlying data delivery infrastructure. Custom transport,
client/engine forks and repairs to native decoding/storage are out of scope for
now; see `## Out of scope`. Use the public API correctly and document its limits
rather than expanding the project to remove them. Internal abstractions may
remain extensible without committing to an alternative transport.

Performance acceptance separates Sonar-owned processing after data delivery
from external preparation/delivery and API-access overhead. Keep end-to-end
startup, throughput and responsiveness measurements visible as integration
diagnostics/regression checks, not guarantees that require changing external
infrastructure. A target blocked by that infrastructure is deferred, not passed.

## Python API

Package `deephaven.plot.sonar`, plugin `plugins/sonar`, import alias `sn`. Shape follows `deephaven.plot.express`: one function per chart, each returns a `Figure`; figures compose with operators; everything is reachable through `Figure.update` and the spec.

### Charts

| Tier | Functions                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| M    | `line`, `scatter`, `bar`, `area`, `ohlc`, `candlestick`, `histogram`, `heatmap`                                                                                                                                                                                                                                                                                                                                                                                           |
| A    | `box`, `violin`, `strip`, `ecdf`, `density_heatmap`, `density_contour`, `funnel`, `waterfall`, `timeline`, `pie`, `sunburst`, `treemap`, `icicle`, `scatter_polar`, `line_polar`, `bar_polar`, `scatter_ternary`, `choropleth`, `scatter_geo`, `line_geo`, `scatter_3d`, `line_3d`, `surface`, `imshow`, `sankey`, `network`, `indicator`, `calendar_heatmap`, `hexbin`, `splom`, `quiver`, `state_timeline`, `sparklines` |
| M    | `sn.mark(table, kind, **channels)` for any mark kind; shortcuts call it. Kinds without a shortcut: (`rule`, `tick`, `errorbar`, `band`, `arc`, `link`, `arrow`, `vector`, `polygon`, `image`, `raster`, `contour`, `mesh`, `voronoi`, `text`)                                                                                                                                                                                                                             |
| M    | `sn.render(fig, path=None, width=800, height=600, pick=None) -> bytes \| HitResult` · `sn.schema() -> dict` · `sn.lint(fig)` ≡ `fig.validate()`                                                                                                                                                                                                                                                                                                                           |
| A    | `sn.pivot(source, rows, columns, values, agg="sum", kind="bar", totals=False, values_as="panes")` · `sn.from_pivot(pivot_table, **same)`                                                                                                                                                                                                                                                                                                                                  |

### Data sources

Every chart function's first argument accepts:

| Input                                                          | Handling                                                                       |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `Table`                                                        | Used as is; ticks                                                              |
| `PartitionedTable`                                             | Key columns join `by`; constituents merge into one source                      |
| `RollupTable` / `TreeTable`                                    | Hierarchy levels become `drilldown` levels (A)                                 |
| Vector / array columns (`group_by`, `rolling_group` output)    | Server `ungroup` to one row per element; row identity kept for hover/selection |
| `InputTable`                                                   | Used as is; ticks                                                              |
| `pandas.DataFrame`, `pyarrow.Table`, `polars.DataFrame`        | `deephaven.pandas/arrow.to_table` (polars via `to_arrow()`); static            |
| `numpy` array + column names, dict of sequences, list of dicts | `deephaven.numpy.to_table` / `new_table`; static                               |

Every chart function takes that source, its data channels (`x`, `y`, `open`, …), `by=None`, then keyword-only groups:

| Group     | Kwargs                                                                                                                                                                                       |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| style     | § Styling                                                                                                                                                                                    |
| axes      | `x_axis=`, `y_axis=` (§ Axes), `log_x`, `log_y`, `range_x`, `range_y`, `calendar`, `category_order`                                                                                          |
| shape     | `line_shape`, `connect_gaps`, `order`, `barmode`, `histnorm`, `cumulative`, `bins`, `range`, `agg`, `marginal`, `timeframes`, `drilldown`                                                   |
| coords    | `geojson`, `feature_id`, `projection`, `center`, `zoom` (geo); `camera` (3D); `theta_range`, `r_range` (polar)                                                                               |
| streaming | `follow`, `window`, `range_buttons`, `autorange`, `downsample` (`"m4"` \| `"sum"` \| `"ohlc"` \| `"density"` \| `"rebin"` \| `False`; default by mark)                                       |
| deephaven | `decay`, `stale_after`, `latency_from`, `hover_table`, `legend_stats_scope`, `replay_scrub`                                                                                                 |
| figure    | `title`, `link`, `legend`, `legend_stats`, `class_name`, `class_names`, `height`, `width`, `rect`, `coords`                                                                                  |
| render    | `interactive`, `hover`, `crosshair`, `tooltip`, `last_value_labels`, `antialias`, `max_fps`, `render_on`, `budget`                                                                           |
| events    | § Events                                                                                                                                                                                     |

### Composition

The layout is a tree: panes are leaves, `/` and `|` are nodes, any depth. Figures are immutable values; operators and `update` return new figures.

| Tier | Expression                                                                                                                                           | Result                                                   |
| ---- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| M    | `a + b` · `sn.layer(*figs)`                                                                                                                          | Overlay (rules below)                                    |
| M    | `a / b` · `sn.stack(*figs, heights=None, share_x=True)`                                                                                              | Vertical node; children share x when their x types match |
| M    | `a \| b` · `sn.beside(*figs, widths=None, share_y=False)`                                                                                            | Horizontal node                                          |
| A    | `sn.facet(fig, row=None, col=None, wrap=None)`                                                                                                       | Repeats any tree per facet tuple; nests                  |
| A    | `sn.grid(mosaic)` · `sn.inset(fig, x, y, w, h)` ≡ `fig.update(rect=(x, y, w, h))`                                                                    | Mosaic string layout; positioned pane                    |
| M    | `sn.hline(y)` `sn.vline(x)` `sn.rect(x, x2, y, y2)` `sn.band(y, y2)` `sn.text(x, y, s)` `sn.marker(x, y, symbol)` `sn.annotations(table, **mapping)` | Annotation figures (single pane); add with `+`           |

- `+` broadcasts like array shapes: pane + pane with the same `coords` merges layers and axes; pane + tree applies the pane to every leaf; trees of equal shape merge leaf-wise.
- `+` on shapes that do not broadcast, or panes with different `coords`, superimposes: the right operand is drawn over the left in the same rect. Panes may overlap; later operands draw on top.
- `/` and `|` accept any trees. `height=`/`width=` on a child sets its weight; `heights=`/`widths=` on the node override. `rect=(x, y, w, h)` in figure fractions places a pane anywhere.
- A shared axis in `/` or `|` draws once at the outer edge; `show_x="all"` / `show_y="all"` draws per pane. Shared axes zoom and follow together.
- A child figure's `title` becomes its pane title; the outer figure's `title` is the figure title.
- Events attach to the layers of the chart they were given on; `update(on_click=…)` on a composed figure applies to all layers.
- Figure-level kwargs on the left operand win; `.update()` on the result overrides both.
- Composition edits the spec; the exported `marks`/`keys` are built lazily at first fetch from the composed sources. A composed figure still exports two tables.

### Axes

| Tier | Surface                                                                                                                                                                                                 |
| ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| M    | `sn.axis(type="auto", side=None, title=None, range=None, log=False, reversed=False, calendar=None, tick_format=None, tick_values=None, follow=False, window=None, range_buttons=None, autorange="fit")` |
| M    | Chart kwargs `x_axis=`, `y_axis=`: an axis name, an `sn.axis(...)`, or a dict                                                                                                                           |
| M    | Figure kwargs `axes={"vol": sn.axis(side="right"), "x_top": sn.axis(side="top")}` declare named axes                                                                                                    |
| A    | `sn.axis(..., scale_mode="linear"\|"percent"\|"indexed", minor_ticks=False, breaks=[], aspect=None)`                                                                                                    |

```python
axes = {
    "px": sn.axis(side="left", title="Price"),
    "vol": sn.axis(side="right", title="Volume"),
    "oi": sn.axis(side="right", title="OI"),
    "x_top": sn.axis(side="top", calendar="USNYSE"),
}
f = (
    sn.line(bars, x="Ts", y="C", y_axis="px")
    + sn.bar(bars, x="Ts", y="Vol", y_axis="vol", opacity=0.4)
    + sn.line(oi, x="Ts", y="OI", y_axis="oi", line_dash="dot")
    + sn.scatter(news, x="Ts", y="Px", x_axis="x_top")
).update(axes=axes)
```

- A pane has `coords` (default `cartesian`; A: `polar`, `ternary`, `geo`, `cartesian3d`, `parallel`) and named axes. Cartesian panes start with `x` (bottom) and `y` (left); polar with `theta`, `r`; 3D with `x`, `y`, `z`.
- Several axes on one side stack outward in declaration order. Any number.
- Layers on different axes share the plot rect with independent scales.
- `y_axis="right"` is shorthand for an auto-named right axis; `y_axis="left"` for the default.
- Wheel zoom in the plot rect scales every axis of the pane proportionally; drag on an axis scales that axis alone; drag an axis title to reorder stacked axes (A).
- Each axis has its own `type` (`time`, `linear`, `log`, `category`, inferred by default), `calendar`, `follow`, `window`, `range_buttons`.
- `follow=True` pins the greatest live nonannotation coordinate. `window` uses core ISO durations (e.g. `"PT2H"`) for time axes or coordinate spans for numeric ones, never row counts.
- Linked figures (`link=`) sync axes by name; auto-named axes (`y_right_1`) link by that name.

### Escape hatches

| Level | Surface                                                                                                                                                                           |
| ----- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1     | Chart kwargs above                                                                                                                                                                |
| 2     | `f.update(**patch)` · `f.update_axes(selector=None, **axis)` · `f.update_layers(selector=None, **channels_and_style)` · `f.update_groups(where, **style)` · `f.update_panes(...)` |
| 3     | `f.spec` (dict, read/write) · `sn.from_spec(spec, tables)` · `f.tables`                                                                                                           |
| 4     | Deephaven table ops on the source before calling a chart function                                                                                                                 |

- `update(**patch)` takes dotted or nested keys: `f.update(x_axis_follow=True)` ≡ `f.update(x_axis={"follow": True})`.
- Layer selectors match by index, chart kind, or a predicate: `f.update_layers(kind="line", line_width=2)`. Group selectors are formulas over `keys` columns.
- `f.spec` validates against the shipped JSON Schema on assignment.
- Transforms with no kwarg (window stats, custom bins, joins) are table ops; the figure reads the result.

### Spec contract

- `sonar-spec` v1: JSON Schema in `plugins/sonar/src/deephaven/plot/sonar/schema/`, documented, versioned by integer with a `version` field; the client accepts the current and previous major.
- The contract is the spec plus the `marks`/`keys` table schema (§ Data model). Any producer that emits both renders.
- Producers: Python. Groovy, other languages, and a JS-only builder are out of scope; the contract leaves them possible.

### `Figure` methods

| Tier | Method                                                            | Effect                                                                                                                                                                |
| ---- | ----------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| M    | `update(**patch)`, `update_axes`, `update_layers`, `update_panes` | Spec patch; ships as one message                                                                                                                                      |
| M    | `spec`, `tables`                                                  | Spec dict; `{"marks": Table, "keys": Table}`                                                                                                                          |
| M    | `to_png(width, height, scale=1) -> bytes`                         | Rendered on the calling session's client; headless renderer when none; blocks ≤ 5 s                                                                                   |
| M    | `describe(audience="agent") -> dict \| str`                       | Panes, axes (type, calendar, range), layers (kind, channel → column:type), groups, row counts, first level, resolved styles, warnings; `"markdown"` and `"alt"` forms |
| M    | `validate() -> list[SonarWarning]`                                | Chart lints (§ Warnings)                                                                                                                                              |
| M    | `estimate() -> dict`                                              | Rows per layer, bytes to client, groups, levels, downsampling engaged, VRAM                                                                                           |
| M    | `sample(layer=0, n=20) -> pandas.DataFrame`                       | Drawn rows with resolved group and style                                                                                                                              |
| A    | `drawings -> Table`                                               | Drawing rows from `state` for the calling session                                                                                                                      |

```python
import deephaven.plot.sonar as sn

price = sn.candlestick(bars, x="Ts", open="O", high="H", low="L", close="C", by="Sym")
vwap = sn.line(bars, x="Ts", y="Vwap", by="Sym", line_dash="dot")
signals = sn.scatter(fills, x="Ts", y="Px", symbol="Side", y_axis="right")
volume = sn.bar(bars, x="Ts", y="Vol", by="Sym", height=1)

f = (price + vwap + signals + sn.hline(100, color="var(--dh-color-negative)")) / volume
f = f.update(
    title="ES",
    x_axis=dict(
        calendar="USNYSE",
        follow=True,
        window="PT2H",
        range_buttons=["PT1H", "P1D", "P5D", "all"],
    ),
    link="desk-1",
    legend_stats=["last", "avg"],
    on_click=lambda e: print(e.group, e.values),
)

trades = sn.line(trades_t, x="Ts", y="Px", by="Sym", link="desk-1")  # zooms with f

# Escape hatch: raw spec
spec = f.spec
spec["panes"][0]["axes"]["y"]["log"] = True
f2 = sn.from_spec(spec, f.tables)
```

- `by` and a categorical `color`/`symbol`/`line_dash` channel partition a chart into groups. Group = distinct tuple.
- A string `x` or `y` makes that axis categorical. `category_order` ∈ `appearance`, `ascending`, `descending`, `value`, or a list.
- `barmode` ∈ `group` (default), `stack`, `overlay`, `relative`.
- `line` and `area` connect rows in table order within a group; `line_shape` ∈ `linear`, `hv`, `vh`, `hvh`, `spline`; `connect_gaps=False` breaks at nulls.
- Axis type inference: `Instant`/`ZonedDateTime`/`LocalDate` → time; `LocalTime` → time of day; numeric, `BigDecimal`, `BigInteger` → linear; string, char, boolean → category. `sn.axis(type=)` overrides. Charts sharing an axis share its type.
- `calendar` on a chart sets the calendar of that chart's x axis; shared axes share it. `session_shading=True` distinguishes open sessions; closed/pre/post periods have zero compressed width.
- Streaming (PR11): `follow=True`, `window="PT2H"` keeps a fixed latest-data-relative span. Pan/zoom pauses the affected viewport, not ingestion; ⏵ catches up immediately. Range buttons select spans and resume; `"all"` fits available live data and is always offered for configured windows, even without explicit range buttons. Reset/double-click restores configured follow/window settings. `autorange` ∈ `fit`, `expand`; following takes precedence over expand. Shared axes follow/pause together; saved panel views retain runtime windows and pause state.
- PR11 adds no snapshots, retention, filtering or subscriptions. Core duration parsing, `.tail`, experimental `time_window` and `update_by` remain the engine tools. Snapshot/catch-up animation and `replay_scrub=True` server filters are separate PR40 work (A); viewport pause does not imply a frozen dataset.
- Blink and ring sources: removed rows fade over `decay` instead of vanishing. `stale_after="5s"` dims a group whose rows stopped ticking. `latency_from="EventTs"` shows render − event time in the HUD and legend (A).
- `legend_stats_scope="visible"` uses settled range/visibility messages to filter the source before server `agg_by`; no public view table is created (A).
- `hover_table=orders` is opt-in tooltip enrichment: a hovered mark triggers a server lookup in `orders` on `by` + x, and only matching detail values return over the widget stream. Nothing extra ships in `marks`; this is not a table of hover events. Lookup cardinality, null handling, caching and stale-response rules must be specified before implementation (A).
- `sn.state_timeline(t, x="Ts", y="Host", state="Status")` run-length encodes `state` server-side into rects per run (A).
- `sn.sparklines(t, values="PxArr", by="Sym", columns=8)` draws a small-multiples grid from vector columns (A).
- `link="name"` syncs the `x` axis range (by axis name), crosshair and hovered group across figures sharing the name on the page. `link=sn.link("name", axes=["x", "y"], hover=True)` chooses what syncs; `selection`/`visibility` sync are reserved and currently rejected with `UNSUPPORTED_OPTION`.
- `sn.annotations(table, kind="Kind", x="X", x2=None, y=None, y2=None, text=None, **style)` maps columns like any chart; literal annotations become rows of a static table.
- `legend_stats` ∈ `last`, `min`, `max`, `avg`, `sum`, `count`, computed server-side per group. `legend` ∈ `right` (default), `left`, `top`, `bottom`, `inside`, `per_pane`, `False`.
- Legend displays only explicitly requested `legend_stats`; `last_value_labels=True` may request `last` for transport without showing it in the legend.
- Debug performance chrome is hidden by default; `performance_hud=True` exposes the profiling button. Automated benchmark URL profiling remains independent of HUD visibility.
- Default legend styling is borderless and Deephaven-native: rounded swatches, soft theme-derived hover, visible keyboard focus, clear labels and muted statistic captions with aligned tabular numeric values. Custom CSS is optional, not required for a polished default.
- Left/right legends pin shared statistic headers above scrolling rows using the same muted typography and aligned columns. Top/bottom retain per-item captions. Header columns derive from all underlying groups, not search results or the virtual window.
- Legend label columns fit content up to 160px (`--sn-legend-label-width`); longer names ellipsize with full row-title hover. Size from all underlying names/statistics, never filtered/windowed rows; vertical legends use available chart height. All automatic styles and `*_sequence` use shared consecutive underlying-group slots, compacting only after data removal, never search/hiding/isolation. `style_persistent=True` opts into first-seen lifetime assignments (default False). This supersedes PR6/6a semantic automatic assignments. Live maps/row channels/rules and theme/domain changes still apply; assignments persist, not frozen values.
- Unified hover tooltip is pointer/keyboard-scrollable: entering holds the current list, wheel/trackpad scrolls without chart zoom, and returning to the plot resumes hover.
- `top/bottom` legends are horizontal and scrollable; `left/right` are vertical. Measure docked legend/colorbar dimensions and last-value text widths, including custom CSS/fonts, to reserve separate non-overlapping lanes. Virtualization uses measured cells in the scrolling direction.
- Horizontal legend search occupies a compact pinned leading slot on the same row as the scrolling traces. `legend_search=True/False` forces search on/off; omitted retains automatic search above ten traces. Disabled search clears its filter and frees the slot.
- Horizontal legends reserve their row and native scrollbar space even with zero search matches, preventing scrollbar visibility/filtering from changing plot height.
- `legend_highlight=True` enables hover highlighting independently of plot `hover`; `legend_dim_opacity=0.3` scales other traces' existing opacity (finite 0–1). These are uniform-only changes, not new channels or subscriptions.
- `timeframes=["1m", "5m", "1h"]` builds one OHLC level per timeframe, picked by zoom or range button.
- `drilldown=["Region", "Country", "City"]` re-filters the source on click and shows a breadcrumb.
- `sn.pivot(source, rows=["Desk", "Strategy"], columns="Month", values=["Pnl", "Vol"], agg="sum")` builds `agg_by` tables per hierarchy depth plus totals; it ticks with the source. Mapping by `kind`: `bar` x = row key, group = column key, y = value; `heatmap` y = row key, x = column key, color = value; `line` x = column key, group = row key; `treemap`/`sunburst` hierarchy = row keys, size = value. Hierarchical row keys drive `drilldown`; several `values` become panes (`values_as="panes"`) or groups (`"groups"`); `totals=True` adds a `Total` category and group.
- `sn.from_pivot(pivot_table)` reads a Core+ `PivotTable`'s source, row/column sources and value aggregations and calls `sn.pivot`; the chart reads tables, not the pivot protocol.
- Figures render standalone, in a dashboard panel, and as a `deephaven.ui` child.

### Styling

Every styling channel `c` takes the same kwargs, generated from the channel registry:

| Kwarg         | Value                                                                                 |
| ------------- | ------------------------------------------------------------------------------------- |
| `c=`          | Literal, column name, or Deephaven formula string (evaluated server-side as a column) |
| `c_map=`      | dict `{value: style}`, a Table (`by` columns + style column), or `"identity"`         |
| `c_sequence=` | List cycled over groups in first-seen order                                           |
| `c_scale=`    | Continuous scale name or list for numeric `c`                                         |
| `c_range=`    | Output range for continuous `c`                                                       |
| `c_default=`  | Style for unmapped values; `None` → palette/theme default                             |

| Tier | Channels                                                                                      | Per-row column | Per-group constant |
| ---- | --------------------------------------------------------------------------------------------- | -------------- | ------------------ |
| M    | `color`, `size`, `opacity`                                                                    | ✅             | ✅                 |
| M    | `symbol` (built-ins or any SVG path), `line_width`, `line_dash`                               | A              | ✅                 |
| M    | `hover_text`, `hover_data=[...]`, `hover_template`                                            | ✅ any count   | ✅                 |
| A    | `stroke`, `stroke_width`, `fill`, `pattern`, `gradient`, `text`, `font_size`, `rotation`, `z` | ✅             | ✅                 |

- A formula channel (``color="Sym == `SPY` ? `red` : null"``) resolves per row or per group depending on which columns it reads; `null` falls through to `c_default`.
- `c_map="identity"` uses the column's values as the style (`color="HexCol"`).
- A Table `c_map` is joined into `keys`; an input table lets styles change at runtime and styles groups that appear later.
- Planned PR6 follow-up, before PR7: `style_map=table` accepts the original typed `by` columns plus any nonempty subset of registered group-style outputs (`color`, `size`, `opacity`, `symbol`, `line_width`, `line_dash`). Require unique keys and compatible output types. Join all requested outputs once into the group dictionary; reuse existing style resolution, with group rules above table outputs and null/missing outputs falling through. Reject overlapping `style_map` and per-channel Table maps explicitly rather than introducing implicit ordering. Export only the union of requested `Style_*` fields across layers; no extra transport tables/subscriptions or Python tick callbacks. Test multi-column keys, simultaneous style edits, deletion/null fallback, future groups, and unchanged mark/style-row GPU payloads.
- Also in PR6a: `by_style=["color", "symbol"]` selects which registered style channels automatically distinguish complete `by` groups, using existing maps, sequences and defaults rather than a separate encoding system. Default to `["color"]` to preserve current behavior; `by_style=[]` disables automatic group styling without changing trace boundaries. Explicit channel encodings/literals, group rules and mapped styles retain precedence over automatic assignments. Validate supported channel names, provide documented automatic sequences/defaults for opt-in channels, and generate the kwarg on chart shortcuts. Keep assignments group-level and stable through ticks, filtering and reload; test default compatibility, multiple channels, explicit overrides, future/removing groups and no added row-style payloads or subscriptions.
- Group style rules: `f.update_groups(where, **style)` stores `{where, style}` in the spec and applies it as an `update_view` on `keys`; `where` is a Deephaven formula over `by` columns and stats (``"Sym.startsWith(`A`) && Last > 100"``). Rules apply in order; later rules win. Rules tick with `keys`.
- `f.update_layers(selector, c="Col")` adds or changes a channel; the figure re-exports tables and the client swaps subscriptions once.
- Precedence: rules → `c_map` → formula/column → `c_sequence` → `c_default` → theme.
- `*_scale` names: `viridis`, `plasma`, `rdbu`, `eq_hist`, or a list of CSS colors.

- Chart chrome (axes, ticks, legend, tooltip, toolbar, breadcrumb, scrubber) is DOM. `class_name=` and `class_names={"legend": …, "tooltip": …}` attach classes.
- Legend CSS variables: `--sn-legend-font`, `--sn-legend-background`, `--sn-legend-border`, `--sn-legend-row-height`, `--sn-legend-item-width` (virtualized horizontal cell width). Layout remeasures CSS/font changes; stats must not squeeze labels into unreadable widths.
- GPU-drawn colors resolve from CSS custom properties `--sn-*` on the container, falling back to `--dh-color-chart-*`. Theme or variable changes re-resolve.
- Numbers and times format with the user's Deephaven settings (`dh.i18n`), overridable with `tick_format` / `hover_template` format specs.

### Interaction

| Tier | Feature                                                                                                                                                                     |
| ---- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| M    | Wheel zoom at cursor, drag pan, drag on axis zooms that axis, drag axis end stretches, double-click reset, `Esc` clears                                                     |
| M    | Shift-drag box select; unselected marks dim to 0.3; selection persists across ticks by row key                                                                              |
| M    | Hover modes `closest`, `x`, `x_unified`; crosshair with axis labels; last-value labels on the y axis per group                                                              |
| M    | Legend: click toggle, double-click isolate, configurable hover highlight/dim opacity, horizontal top/bottom docks, measured non-overlapping chrome, search box, virtualized above 50 items, stats columns |
| M    | Toolbar: zoom/pan/select mode, reset, follow ⏵/⏸, range buttons, PNG, "open as table", fullscreen                                                                          |
| M    | Context menu: copy value, copy group, open group as table, hide group, reset                                                                                                |
| M    | View state (ranges, hidden groups, mode) persists in dashboard panel state                                                                                                  |
| M    | `interactive="full"` (default) \| `"view"` (zoom/pan only; no pick pass, hover, tooltip, crosshair) \| `"static"` (one render pass per tick)                                |
| M    | Per-feature toggles override the preset: `hover`, `crosshair`, `tooltip`, `legend`, `legend_stats`, `last_value_labels`, `antialias`, `toolbar`, `context_menu`             |
| M    | Cadence: `max_fps=`, `render_on="tick"` \| `"interval:250ms"`; redraws skip when a delta lands outside the visible range and `follow` is off                                |
| A    | `budget="auto"` degrades in order AA → pick pass → hover → labels → fps cap when GPU frame time exceeds budget, and restores when it recovers; `budget_ms=` sets the target |
| A    | Lasso select, multi-brush, colorbar range brushing, legend drag to reorder, bring group to front on hover                                                                   |
| A    | Drawing tools: trend line, horizontal/vertical line, rect, fib retracement, text; magnet snap; stored in `state`                                                            |
| A    | Range slider / overview + detail, keyboard pan/zoom, touch pinch/pan                                                                                                        |
| A    | Spike lines, `hover_data` tables, 3D orbit/dolly, geo pan/zoom, replay scrubber                                                                                             |
| A    | Accessibility: ARIA roles on chrome, keyboard focus through legend/axes/toolbar, "open as table" as data fallback, high-contrast theme                                      |

### Events

| Tier | Parameter                                     | Fires on                              | Payload                                                         |
| ---- | --------------------------------------------- | ------------------------------------- | --------------------------------------------------------------- |
| M    | `on_click`                                    | Mark click                            | `pane`, `layer`, `group`, `values`, `x`, `y`                    |
| M    | `on_double_click`                             | Plot area double click                | `x`, `y`                                                        |
| M    | `on_hover`, `on_unhover`                      | Hovered mark changes (16 ms throttle) | as click, or `None`                                             |
| M    | `on_select`, `on_deselect`                    | Box select released / cleared         | `pane`, `ranges` (per axis), `layers: [{layer, groups, count}]` |
| M    | `on_relayout`                                 | Zoom/pan settled (250 ms)             | per pane: `axes: {name: range}`, `follow`                       |
| M    | `on_legend_click`, `on_legend_double_click`   | Legend item                           | `group`; return `False` to cancel default                       |
| M    | `on_annotation_click`                         | Annotation                            | annotation row                                                  |
| A    | `on_draw`, `on_draw_change`, `on_draw_delete` | Drawing tools                         | drawing row                                                     |
| A    | `on_drilldown`                                | Level change                          | `path`                                                          |
| A    | `on_range_button`                             | Range button                          | `label`                                                         |

- `group` is a dict of `by` column → value. `values` is a dict of channel → value for the row.
- Callbacks run in the execution context captured at figure creation.

## Data model

Per figure the server exports one spec and two transport tables. Client connections per figure: one widget message stream, one `marks` subscription and one `keys` subscription. Drawing tools optionally create a server-side `state` input table, written through the widget stream. Selection and view state stay client-side and emit callbacks; they do not create input tables. Layers, panes, facets, groups, annotations and levels add rows and columns to the transport tables.

| Table   | Tier | Columns                                                                                                                                                                                                             |
| ------- | ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `marks` | M    | `Layer` int (stable id), `GroupId` long, `Lod` int, `RowIdHi`/`RowIdLo` int, typed slots `F0…` double, `I0Hi`/`I0Lo` int pairs, `C0…` long category hashes; `Facet` int (A), `Ord` long (A)                  |
| `keys`  | M    | `Kind` int (0 group \| 1 category \| 2 calendar session), `Layer` int, `Axis` string, `Id` long, encoded `Key` string, `Label` string, `Order` long, normalized `B0…` string display columns; optional style and stat columns |
| `state` | A    | Optional drawing input table: `Session` string, `Name`, `Pane`, `Layer`, `RowId` long, `Points` double[], `Style` string                                                                                                                |

Spec (JSON, versioned): layout tree (vstack \| hstack \| overlay \| pane, weights), per-pane named axes, layers (mark, channel → slot, style, pane, `x_axis`, `y_axis`, kind: data \| annotation), facets, coords, calendar breakpoints, LOD levels/timeframes, assets, link name, events. PR 1 preserves future feature metadata in JSON `options`; those features become structural fields only when implemented.

- `marks` merges selected layer/LOD views and facets into one transport table. Public figure tables retain raw/supplied rows for roundtripping; PR13 client connections derive bounded lazy views instead of eagerly retaining every complete level. Annotations are layers of kind `annotation` (marks `rule`, `rect`, `text`, `point`) and live in the same table.
- Slots are typed. A per-figure allocator packs each layer's channels per type from zero, so `n` per type = the largest count any single layer needs, not the sum. A line + point + ohlc figure has one `i64` slot (x) and four `f64` slots.
- Any channel may be any type: time on y, categories on y, exact int64 counts, all use the same slots.
- `keys` is the `merge` of group rows (from `select_distinct(by)` per layer joined to stats) and category rows (from `select_distinct(axis_col)`).
- Level and range choice is one compound `where` on `marks`; changing it swaps the filtered handle under the single subscription.
- `GroupId`, `cat` slots, and `keys.Id` are any long that is unique per value tuple and identical between `marks` and `keys`; the client only joins them. The Python producer uses 64-bit murmur3 over a length-prefixed encoding of the tuple (§ Implementation). The client assigns dense slots on first sight.
- `RowId` identifies a source row within its layer; the full identity is `(Layer, RowIdHi, RowIdLo)`. Default IDs are engine-assigned monotonic longs stored by `update` without column/position dependencies. They survive modifications and shifts, but remove/add creates a new identity, including sorting that represents moves this way. Supply `row_id="ExistingLong"` when identity must survive such upstream operations or reconstruction; it must remain unique and non-null.
- `Layer` ids are local to a figure and stable under updates. Composition remaps collisions without mutating its operands. PR 1 re-materializes exports lazily after explicit spec assignment; incremental live spec patches arrive later.
- Palette index is keyed by group value `Id` across layers: the same `Sym` is one color in every layer. Assignment persists for the figure lifetime and in panel state; new groups take the next free index.
- All ranges in events and the link bus, and temporal drawing coordinates in `state`, are wall-clock; a figure with a calendar converts at its edge.
- `i64` slots keep full precision in the shader. `f64` slots render at f32 after per-frame origin subtraction.
- Category positions live in a per-axis position buffer; re-sorting rewrites that buffer, data stays put.
- A group row with no mark rows draws nothing and still appears in the legend.
- Hover on a row with `Lod > 0` shows the bucket's aggregates (min, max, first, last or the layer's aggregation) and the bucket span.
- Literal annotations are a `new_table`; table-driven ones are the user's table `update_view`ed into the layer schema.
- Applications can build their own tables or source filters from `on_select`, `on_deselect` and `on_relayout`; Sonar does not maintain selection or view tables.
- Assets (geometry, images) ship once over the message stream.

## Downsampling and levels

- A level is a server-side aggregation of a layer per group per bucket of its x axis. PR13 implements continuous line/area `m4` (min, max, first, last) and bar `sum`; `False` disables. OHLC `ohlc`, scatter `density` (2D bins, A) and heatmap `rebin` remain later reducers, not claims about PR13. Categorical layers remain raw.
- PR13 uses exact fixed-duration time widths (1, 5, 15, 100 and 500 ns/us/ms, then `1s`, `5s`, `15s`, `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `1w`, then ×4); numeric axes use `w₀·4ᵏ`. Widths are declared virtually through the scalar type's range. Initial coarse delivery targets 1,000 representatives across groups per layer, accounting for four M4 representatives per bucket; growth selects higher levels without rebuilding a figure. Session/month-aligned widths, `levels=` overrides and named OHLC `timeframes=` remain follow-ups.
- Per layer the client picks the **finest** width targeting two representatives per horizontal pixel across source groups (four per M4 bucket, one per sum bucket), or filtered level 0 when it fits `max_raw_rows`. Gaps, overfetch and the minimum bucket per group can exceed the target. The engine verifies exact raw counts, including connected edge neighbors; a ticking raw view has an engine-native aggregate fallback if it grows over budget. All picks merge into one marks export.
- PR13 builds levels lazily instead of merging every complete pyramid eagerly: coarse levels cover the source, fine levels cover complete visible buckets, and a small connection-owned LRU bounds retained levels. Navigation immediately reprojects frozen GPU geometry; compound refinement waits for 250 ms of quiet input, discards obsolete replies and cancels pending snapshot subscriptions. Live changes sync when the gesture ends; replacement snapshots preserve the viewport. LOD native subscriptions default to 100 ms, still subject to the source update-graph cycle. Kind-3 rows in existing keys carry live whole-source bounds/counts; axes/follow do not jump to the filtered subset. Per-tick aggregation remains inside Core; the control plane has no Python tick listener.
- P: when level 0 fits the VRAM budget, aggregation runs on the GPU per frame instead.

## Calendars

- Server adds exact business nanoseconds relative to the registered core calendar's first valid local midnight; that axis's `i64` slot carries the business coordinate. `wall:<channel>` slots retain the original absolute timestamps.
- Client plots business coordinates linearly; tick/crosshair labels and public ranges invert through kind-2 session breakpoints in the existing `keys` table. The full finite core schedule is sent once, so ticks need no metadata refresh or control round trip. Calendar validity determines schedule size; long calendars have a disclosed initial dictionary cost. This replaces the original spec-embedded breakpoint proposal without adding subscriptions.
- Buckets, timeframes and `window` on that axis use `XBiz`; closed periods occupy zero width.
- Session shading alternates core-defined open intervals, including early closes and split sessions. Closed/pre/post-market time cannot occupy a band after compression; subpixel session shading is omitted. At collapsed seams inversion chooses the next open; hover/click preserve exact raw timestamps. Inverse padding outside finite coverage clamps to covered edges.

## Rendering

- One `GPUDevice` per page from PR 3, shared by every figure; one canvas context per figure; chrome in DOM. WebGL2 backend (A) behind the same interface with a capability table; features it lacks disable per figure.
- Marks: instanced quads (segments, bars, rects, wicks), SDF symbols, triangulated polygons, textured rasters, indexed meshes. One pipeline per mark type, cached per device.
- Hover, click, select resolve through a pick target (`layer`, group slot, mark slot per pixel; marks render with a minimum hit size). Hit testing is O(1) in data size. Box/lasso resolve by region readback. `x`/`x_unified` hover uses a per-group binary search on the draw index.
- Hidden groups, color changes, dimming, z-order: one write to the per-group buffer; no data re-upload.
- Overlapping panes draw in operand order; each pane clips to its rect.
- Redraw on delta, interaction, resize, or theme change only; deltas coalesce per `requestAnimationFrame`.
- Deterministic: same source state and spec → same palette assignment, layout and pixels; `seed=` fixes jitter and force layouts.
- Every chrome element carries `data-testid` (`legend-item-<group>`, `axis-<name>`, `toolbar-<action>`); `window.__sonar.figures[id]` exposes ranges, hidden groups, level, and `pick(x, y)` for test drivers.
- Text: DOM for ≤ 5k labels (A); MSDF atlas with GPU label placement beyond (P).
- Coordinates (polar, ternary, geo projections, 3D camera, log, percent/indexed) are vertex-shader functions; the CPU computes nothing per vertex.
- Below `SonarChart.tsx` nothing touches `window`, `document` or CSS: the renderer takes a canvas handle (`HTMLCanvasElement` or `OffscreenCanvas`) and a resolved theme object; `DeltaSource` speaks typed arrays and int64 row ids.
- P: render worker + `OffscreenCanvas` for Sonar-owned work after supported API extraction; one `GPUDevice` per page across all figures; slab arena with compaction; frame budget 8 ms at 4K with degradation order AA → label placement → LOD refinement. Workers do not replace native ingestion or promise to remove its main-thread stalls.

## Benchmark

`plugins/sonar/benchmark/` ships in PR 4; every later PR adds or extends a scenario.
The implemented driver measures the installed widget and real engine transport;
it owns the server/browser lifecycle. Hardware acceptance and software CI
regression measurements are explicitly separate.
Plotting-only scenarios start with delivered typed batches and report arena,
sync/upload, rendering and interaction costs separately. They complement, never
stand in for, the installed-widget measurements. End-to-end absolute targets
below are historical unmet aspirations where they depend on external delivery;
they are not requirements to implement out-of-scope transport.

| Command                                                                                       | Does                                         |
| --------------------------------------------------------------------------------------------- | -------------------------------------------- |
| `python benchmark/server.py --scenario line_by --groups 200 --rows 10_000_000 --rate 100_000` | Server with a synthetic ticking source       |
| `npm run benchmark -- --scenario line_by`                                                     | Drives Chrome via Playwright; prints metrics |
| `npm run benchmark -- --compare results/a.json results/b.json`                                | Diff two runs                                |

| Metric            | Source                                    |
| ----------------- | ----------------------------------------- |
| `fps`             | GPU-completed frames over the measurement window; rAF cadence is separate |
| `cpu_ms/frame`    | Main-thread time per frame                |
| `gpu_ms/frame`    | `timestamp-query` when available          |
| `ingest_rows/s`   | Rows applied to the arena per second      |
| `ingest_ms/batch` | Delta apply + upload per update           |
| `first_paint_ms`  | Model construction → completed data frame; figure-open latency is also reported |
| `pick_ms`         | Null in PR4; hover resolve time once implemented |
| `vram_mb`         | Owned GPU buffer MiB; textures/swapchain/driver memory are not observable |

- Implemented scenarios: PR4 `line_by`, `scatter_1m`, `append_only`, `churn`; PR5 `ohlc_stream`, `heatmap_tick`, `histogram_tick`, `bar_tick`. The requested source rate is reported separately from measured aggregated mark ingestion; these row rates are not interchangeable. Planned additions: `scatter_density_50m`, `zoom_lod`, `categories_10k`, `panes_6_linked`, `annotations_10k`, `labels_1m`, `choropleth`, `dashboard_50`.
- Results write `benchmark/results/<scenario>-<date>.json`; an in-chart HUD toggle shows live `fps`/`cpu`/`gpu`/`vram`.
- CI runs `scatter_1m` and `line_by --groups 20 --rows 1_000_000` per PR with a 20% regression gate on `cpu_ms/frame` and `ingest_rows/s`.
- PR4 CI explicitly uses software rendering and 60-second measurement windows; it calibrates when no comparable main-branch baseline exists. The workflow is implemented but not yet executed on GitHub.
- `--headed` enables native Metal where headless Chromium exposes SwiftShader. `--assert-targets` rejects proxy workloads and software adapters. Startup reads are synchronous with the native API; shorter subscription intervals can amplify full-index scan cost rather than smooth input.

## Errors

| Code                      | Cause                                                    | Hint                                                                         |
| ------------------------- | -------------------------------------------------------- | ---------------------------------------------------------------------------- |
| `WEBGPU_UNAVAILABLE`      | `navigator.gpu` missing or adapter request fails         | Chrome/Edge 113+, Safari 26+, Firefox 141+; WebGL2 fallback once PR 39 ships |
| `UNSUPPORTED_COLUMN_TYPE` | Channel column is an object type with no scalar coercion | Extract a scalar with `update_view`                                          |
| `AXIS_TYPE_MISMATCH`      | Layers on one axis mix time, numeric, category           | Convert one layer or give it its own axis                                    |
| `GROUP_HASH_COLLISION`    | Two group or category tuples hash equal                  | Add a `by` column                                                            |
| `HISTOGRAM_RANGE_EMPTY`   | `range=None` and x has no rows at creation               | Pass `range=`                                                                |
| `GEOMETRY_KEY_MISSING`    | Row key absent from geometry asset                       | Row skipped; count in legend                                                 |
| `LAYOUT_TOO_LARGE`        | Force/sankey/beeswarm over 10⁴ items                     | Aggregate first                                                              |
| `VRAM_BUDGET`             | Level 0 or per-group buffers exceed budget               | Server LOD used; warning in legend                                           |
| `DEVICE_LOST`             | GPU device lost                                          | Re-initializes once, then shows the error                                    |

Python raises `ValueError` for `UNSUPPORTED_COLUMN_TYPE`, `AXIS_TYPE_MISMATCH`, `HISTOGRAM_RANGE_EMPTY` at creation. The rest surface in the panel.

### Warnings

`validate()` returns these; the panel shows a ⚠ badge listing them. `strict=True` on any chart function turns them into errors.

| Code                | Condition                                                   |
| ------------------- | ----------------------------------------------------------- |
| `EMPTY_LAYER`       | Layer has 0 rows at creation                                |
| `NULL_CHANNEL`      | A channel column is entirely null                           |
| `CONSTANT_SCALE`    | Continuous scale on a column with one distinct value        |
| `UNSORTED_X`        | Line/area group with x out of table order (sampled)         |
| `DUPLICATE_X`       | Line group with repeated x values                           |
| `MANY_CATEGORIES`   | > 100 categories on one axis                                |
| `MANY_GROUPS`       | > 500 groups with `legend=False`                            |
| `OUT_OF_RANGE`      | Explicit `range` excludes all data                          |
| `TIME_AS_CATEGORY`  | Time-typed column on a category axis                        |
| `CALENDAR_NON_TIME` | Calendar on a non-time axis                                 |
| `BY_IS_CHANNEL`     | `by` column also used as a numeric channel                  |
| `RAW_OVER_BUDGET`   | `downsample=False` with more rows than `max_raw_rows`       |
| `HOVER_WIDE`        | `hover_data` adds more bytes per row than the data channels |

## Implementation

| Path                                                                                                                                  | Contents                                                                                                                                                               |
| ------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `plugins/sonar/src/deephaven/plot/sonar/__init__.py`                                                                                  | Chart functions, `mark`, `layer`/`stack`/`beside`, annotations, `axis`, `link`, `from_spec`                                                                            |
| `.../sonar/_register.py`                                                                                                              | `Registration`, `create_js_plugin`                                                                                                                                     |
| `.../sonar/charts.py`, `.../sonar/_charts.py`, `tools/gen_charts.py`                                                                  | `CHARTS` registry; generated chart functions; generator                                                                                                                |
| `.../sonar/pipeline.py`, `formulas.py`, `errors.py`                                                                                   | Staged pure pipeline; formula builders; error codes                                                                                                                    |
| `.../sonar/inspect.py`, `lint.py`, `render.py`, `plugins/sonar/headless/`, `plugins/sonar/AGENTS.md`, `.github/skills/sonar/SKILL.md` | `describe`/`estimate`/`sample`; warning rules; headless renderer client + Playwright script; agent catalog + verify-loop skill                                         |
| `.../sonar/spec.py`, `.../sonar/schema/sonar-spec.v1.json`                                                                            | Spec dataclasses ↔ JSON, JSON Schema validation, patch diff                                                                                                           |
| `.../sonar/figure.py`                                                                                                                 | Immutable `Figure`, `+` `/` `\|` operators, `update_*` selectors, internal pane/layer/axis, events                                                                     |
| `.../sonar/tables.py`, `.../sonar/sources.py`                                                                                         | `marks`/`keys` builders: typed slot allocator, hashes, i64 split, stats, `*_map` joins, layer merge; source coercion (pandas, arrow, numpy, dict, partitioned, rollup) |
| `.../sonar/transforms/`                                                                                                               | bin, hexbin, stack, dodge, quantile, density, ecdf, rollup, timeframes, pyramid                                                                                        |
| `.../sonar/calendar.py`                                                                                                               | `XBiz`, breakpoints, sessions                                                                                                                                          |
| `.../sonar/coords.py`, `assets.py`, `state.py`, `pivot.py`                                                                            | A-tier surfaces; `pivot.py` builds per-depth `agg_by` + totals and adapts Core+ `PivotTable`                                                                           |
| `.../sonar/communication/`                                                                                                            | `FigureType`, `MessageStream`: `FIGURE`, `SPEC_PATCH`, `EVENT`, `PNG`                                                                                                  |
| `plugins/sonar/src/js/src/SonarPlugin.ts`                                                                                             | `WidgetPlugin`, `supportedTypes: 'deephaven.plot.sonar.Figure'`                                                                                                        |
| `.../js/src/transport/DeltaSource.ts`, `transport/jsapi/`                                                                             | Delta interface; JS API `subscribe` implementation                                                                                                                     |
| `.../js/src/model/SonarModel.ts`                                                                                                      | Spec, groups/categories maps, level selection, link bus, event send; DOM-free                                                                                          |
| `.../js/src/model/MarkArena.ts`                                                                                                       | Row key → slot, per-group index lists, free list, delta apply; DOM-free                                                                                                |
| `.../js/src/gpu/Backend.ts`, `gpu/webgpu/`, `gpu/webgl2/` (A)                                                                         | Device, buffers, pipelines, pick pass, WGSL/GLSL                                                                                                                       |
| `.../js/src/gpu/marks/`, `gpu/coords/`, `gpu/compute/` (P)                                                                            | One module per mark; coordinate functions; M4/density shaders                                                                                                          |
| `.../js/src/overlay/`                                                                                                                 | Axes, legend, tooltip, crosshair, toolbar, context menu, breadcrumb, scrubber (React)                                                                                  |
| `.../js/src/interaction/`                                                                                                             | Pointer state machine, selection, drawing tools, keyboard, touch                                                                                                       |
| `.../js/src/theme/SonarTheme.ts`                                                                                                      | `--sn-*` / `--dh-color-chart-*` resolution, palettes, scales, `dh.i18n` formats                                                                                        |
| `.../js/src/link/LinkBus.ts`                                                                                                          | Page-level pub/sub keyed by `link` name                                                                                                                                |
| `.../js/src/worker/` (P)                                                                                                              | Render worker, `OffscreenCanvas`, message protocol                                                                                                                     |
| `.../js/src/geometry/` (A)                                                                                                            | earcut, TopoJSON, projections, contour, voronoi                                                                                                                        |
| `.../js/src/SonarChart.tsx`, `SonarChartPanel.tsx`                                                                                    | Component + dashboard panel with persisted state                                                                                                                       |
| `plugins/sonar/benchmark/`                                                                                                            | `server.py`, Playwright driver, metrics, HUD, results                                                                                                                  |
| `plugins/sonar/docs/`                                                                                                                 | Sidebar, one page per shortcut, grammar, styling, axes, interaction, events, linking                                                                                   |
| `tests/sonar.spec.ts`                                                                                                                 | Playwright e2e                                                                                                                                                         |

Dependencies: `deephaven-plugin`, `deephaven-plugin-utilities`, `@deephaven/plugin`, `@deephaven/jsapi-types`, `@deephaven/components`, `@webgpu/types`. A: `earcut`, `d3-geo` (projection math ported to WGSL), `topojson-client`. P: MSDF atlas build step. Custom transport dependencies are not planned.

Code shape (Python):

- Chart functions are generated. `charts.py` holds a `CHARTS` registry (kind → channels, defaults, allowed kwargs, doc fragments); `tools/gen_charts.py` writes `_charts.py` with explicit keyword-only signatures and docstrings, checked in; CI fails if regeneration differs.
- One pure pipeline: `coerce_source → resolve_channels → infer_axes → allocate_slots → build_marks → build_keys → emit_spec`. Each stage maps one frozen dataclass to the next. No shared args dict, no `locals()`, no mutation across stages.
- Spec dataclasses in `spec.py` are the source of truth; the JSON Schema and the TS types are generated from them. Kwarg, JSON and TS names are identical.
- Every Deephaven formula string is built in `formulas.py` (`i64_split`, `hash64`, `m4_bucket`, `biz_nanos`, …) with string-level tests.
- Per-kind behavior is data: `MARK_DEFAULTS`, `DOWNSAMPLE_DEFAULTS`, `AXIS_INFERENCE` dict literals.
- `errors.py` defines every code in § Errors; the pipeline raises `SonarError(code, **context)`.
- Operators delegate: `__add__` → `layer`, `__truediv__` → `stack`, `__or__` → `beside`.
- Golden tests: per chart function, input → expected spec JSON + `marks`/`keys` column schema under `test/golden/`.
- ruff per-plugin config: `C901` ≤ 10, `PLR0913` ≤ 8 (generated file exempt), `PLR0915`, `E501`; `mypy --strict`; modules ≤ 400 lines.
- Python minimum is 3.10. Every function, including private helpers, tests and generators, has a concise purpose docstring; an AST test enforces this.

- Hashes: Guava `Hashing.murmur3_128().hashUnencodedChars(encoded).asLong()`. Each tuple value encodes as `<Java-type>:N;` for null or `<Java-type>:V<UTF-16-length>:<String.valueOf(value)>;`; concatenate values, with `""` for the empty tuple. An engine count over distinct `(Id, Key)` pairs rejects null hashes or collisions; repeated tuples are allowed. Shared vectors live in `test/hash_vectors.json`.
- `i64` split: use Java `Long.rotateRight(v, 32)` and boxed `Long.intValue()` for the high word, and boxed `Long.intValue()` for the low word. Deephaven's parser rejects `>>`, and null-aware casts can change raw bits. Restore JS API null words to `0x80000000` before recombination. Instant/ZonedDateTime use epoch nanos, LocalDate epoch days, LocalTime nanos since midnight; the spec retains the dtype. The shader subtracts a per-frame origin in u32 math before converting to f32.
- Slot map keyed by `(Layer, Lod, RowId)`; physical row keys locate transport changes only, never replace semantic identity. Unsafe physical keys (magnitude ≥ 2⁵³) fail explicitly. A filter swap diffs old and new snapshots by semantic identity and cell values, producing only the required dirty ranges.
- `DeltaSource.start(onUpdate, onError)` delivers typed column-major `snapshot` or `delta` updates and closes idempotently. Deltas remove pre-shift keys, remap surviving physical keys simultaneously, then add/modify post-shift keys. `transport/jsapi/` adapts `SubscriptionTableData` without exposing native API objects to the model.
- PR 2 live testing found that public JS API updates discard native shift ranges. The accepted adapter reconciles the complete row-key index on every update: O(total subscribed rows), but no unchanged-cell reads or table resends. Removing that limitation through native shift exposure or replacement transport is out of scope. Do not claim delta-only end-to-end performance; arena-only benchmarks do not measure this cost.
- Exported tables live in a figure-owned `LivenessScope`; `Figure.close()` releases this figure's ownership. Composed/imported values retain independent source references. Client disconnect must not close a figure shared with another client.
- Arena: typed column buffers grown by doubling; active-bit tombstones + free list; exact dirty ranges and affected groups. PR 3 binds GPU buffers and issues `writeBuffer` per contiguous range. P: slabs and compaction at 25% free.
- Per-group draw index rebuilt only for groups touched by a delta; tail append is O(1).
- Per-group buffer: color, symbol, width, dash, opacity, visibility, z, pane, `x_axis`, `y_axis` indexes, scale-mode origin. 64 bytes per group, indexed by the figure-wide palette slot of the group value `Id`. Axis transforms live in a storage buffer indexed by axis id; pane rects in another.
- Category position buffer per axis; order recomputed from `keys.Order` on tick.
- Symbol atlas: built-in shapes plus user SVG paths rasterized to SDF on first use.
- Legend stats: group rows = `distinct.natural_join(source.agg_by([last, avg…], by=by))` before the `keys` merge.
- Filter swap: build `marks.where(expr)` for the new picks, subscribe, then close the old handle after the first snapshot; at most two `marks` handles exist for one update cycle.
- Layout tree → pane rects by recursive weighted split, minus stacked axis widths per side; one scissor per pane; axes per pane in DOM.
- `LinkBus` is a module-level `EventTarget` carrying wall-clock ranges; dashboards in different iframes stay unlinked.
- `to_png`: server sends `PNG` request; the client renders at the requested size into an offscreen texture, `toBlob`, replies. With no connected client, `render.py` runs the headless renderer (`plugins/sonar/headless/`, Chromium with `--enable-unsafe-swiftshader`) against the figure's export tickets.
- `sn.schema()` and `AGENTS.md` are generated from the chart and channel registries by `tools/gen_charts.py`; `--check` covers them.
- Drawing tools create one keyed `state` `InputTable` per figure only when the first drawing is created or drawings are explicitly restored, scoped by session and written through the widget message channel. Merely showing the drawing toolbar or reading an empty `drawings` result must not allocate an input table. Selection and relayout never write to it.
- Scale modes `percent`/`indexed`: per-group origin found by binary search over the group index on the CPU per relayout (PR 21); compute shader in PR 45.
- Layout transforms (treemap, sunburst, force, sankey, beeswarm, dendrogram) run on the client over the `keys`-sized aggregate; CPU up to 10⁴ items.
- Density raster: 2D bins as a texture; `eq_hist` via a 256-bin histogram per frame on the CPU (A) or GPU (P).
- Geometry assets triangulate with earcut once; feature id → slot. Projections ported to WGSL; JS copies for tick labels.
- WebGL2 backend compiles GLSL from the same mark descriptors; storage buffers become textures, vertex pulling via `gl_VertexID`.
- Flight transport fetches via `shareObject` tickets; Barrage deltas apply in the worker; `DeltaSource` interface unchanged.
- Reuse `DheSafeCallbackWrapper` and the `MessageStream` push pattern from `plugins/tradingview-lightweight`.

### Optional overhead is lazy

- Unused optional features must not create engine tables/aggregations, subscriptions, workers, GPU buffers/pipelines, timers or background polling. Allocate expensive resources when the feature is enabled and actually needs them, not at figure construction or because a toolbar control exists.
- Keep essential rendering and requested preprocessing eager where correctness or startup requires them. Laziness must not defer validation, hide errors or move a large synchronous initialization onto the first pointer event; expensive activation should be asynchronous, bounded and visibly loading when needed.
- Drawings allocate storage on first create/restore. `hover_table=` performs lookups only for an active hover requiring details; coalesce requests, bound caches and discard stale replies. Legend statistics create only requested aggregations. Pick resources require enabled picking; export textures/headless processes require an export request. Profiling/HUD polling requires profiling to be enabled.
- Cache reusable resources with explicit owners and bounded lifetimes. Stop optional work when disabled or hidden where safe; release transient resources after use and owned resources on disposal. Retain persistent drawing content until explicitly cleared or its owner closes.
- Each expensive optional feature adds a test proving the unused path allocates none of its resources, repeated activation does not duplicate work, and disabling/disposal stops its recurring work. Benchmarks compare feature-off and feature-on costs without excluding activation latency.

## Stack

Each PR targets the preceding non-deferred PR. PR 15 retains its numbered position
but is deferred; the user will undertake it if and when needed. Later PRs skip it
unless explicitly resumed. Target ~800 added lines, tests and docs included.
PR 1 exceeded that estimate: ~2,200 handwritten Python lines including tests and
generation tooling, plus generated constructors/contracts/goldens and docs. Its
complete foundation scope is retained as requested; later estimates remain targets,
not measured results.
PR 2 also exceeded the estimate: ~2,700 handwritten JS/TS lines including tests,
plus packaging/configuration, generated contracts, and docs. This includes
ownership/error paths, the native iterator regression, and row-shift reconciliation;
it contains no renderer.

| #   | Tier | PR                                  | Contents                                                                                                                                                                                                                             | ~Lines |
| --- | ---- | ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------ |
| 1   | M    | Python foundation                   | Python 3.10+ package, fetch-only registration, spec v1 + generated JSON Schema/TS, recursive composition and `update_*`, `from_spec`, two-table engine pipeline, converters, tests and CI; no renderer yet                              | 2,200 handwritten Python + generated assets/docs |
| 2   | M    | JS model                            | Model-only plugin, widget bootstrap, typed `DeltaSource` + JS API reconciliation, `SonarModel`, `MarkArena`, dictionary/palette slots, conformance/lifecycle tests and arena benchmarks                                                                                                      | 2,700 handwritten JS/TS + packaging/generated assets/docs |
| 3   | M    | Renderer core                       | `Backend`, page-level `GPUDevice`, DOM-free renderer, line/point pipelines, DOM axes (time/linear/log/category), `SonarTheme`, `dh.i18n` formats, wheel zoom/pan, errors                                                             | 800    |
| 4   | M    | Benchmark harness                   | Real engine/server + installed-widget Playwright driver, metrics/GPU timestamps/HUD, comparable regression gates; dirty-run storage, bulk initialization, circular rolling GPU geometry, one-frame backpressure                                                                                  | ~2,000 added JS/Python lines incl tests; net ~1,900 |
| 5   | M    | Marks                               | bar (barmode, categories), area, rect/heatmap, ohlc/candlestick, rule; histogram/heatmap transforms; line shapes                                                                                                                     | 800    |
| 6   | M    | Styling v1                          | Channel registry + generated kwargs, color scales + colorbar, size, opacity, group symbol/width/dash, formula channels, `identity`, Table maps, `update_groups` rules, `update_layers` channel changes, `class_names`, CSS vars docs | 800    |
| 6a  | M    | Group styling controls              | `style_map=Table` keyed by original `by` columns, one join for multiple styles, `by_style` automatic channel selection (default color), sparse requested keys schema, shared precedence/validation and live-delta tests; before PR7 | TBD |
| 7   | M    | Pick + hover + legend               | Pick pass, hover modes, crosshair, tooltip templates, `hover_data`, last-value labels, legend toggle/isolate/search/virtualize/stats                                                                                                 | 800    |
| 7a  | M    | Startup + plotting ingestion        | Full startup timeline and CPU profiling; dedicated initial snapshot indexing; responsible supported-API subscription/extraction; preserve exact identities, replacement diffs and two subscriptions. Separate external limits from internal costs; no custom transport or upstream changes. | TBD |
| 8   | M    | Zoom, select, toolbar, render modes | Axis drag, box select + dim, toolbar, context menu, PNG, `Esc`, events (select/deselect/relayout/dblclick), persisted state, `interactive` presets, toggles, `max_fps`, `render_on`                                                  | 800    |
| 9   | M    | Layout tree + named axes            | `/` `\|` tree, weights, `rect=`, shared axes, `+` broadcast/superimpose, named axes on any side; retain unbounded per-draw transforms without another storage binding                                                                  | TBD    |
| 10  | M    | Annotations                         | Literal and mixed-kind table-driven annotation layers in `marks`, hline/vline/rect/band/text/marker, shared GPU text/picking/export, `on_annotation_click`                                                                          | ~1,250 incl tests/docs/generated API |
| 11  | M    | Streaming UX                        | Client-only `follow`, core-normalized `window`, `range_buttons`, `autorange="fit"/"expand"`, per-axis viewport pause/resume and saved state; no server snapshots or new data policies                                                   | TBD incl tests/docs |
| 12  | M    | Calendar                            | Core business coordinates, finite kind-2 session dictionary, exact raw timestamps, open-session shading, wall-clock interactions and business-time following                                                                          | ~1,530 added incl tests/docs |
| 13 | M | LOD pyramid | Lazy M4/sum levels, bounded level selection, filtered level 0, `zoom_lod` scenario | ~2,500 |
| 14  | M    | Linked figures                      | `LinkBus`, `link=`, synced range/crosshair/hover group                                                                                                                                                                               | 400    |
| 14a | M | External view control + filtering | View-scoped controller independent of dh.ui; search/visibility/window/follow/ranges/pan/zoom/reset actions and change events; optional lifecycle hook; dx-compatible `filter_by`/`required_filter_by` host integration and engine gating; preserve widget/GPU identity and two steady-state subscriptions. Define targeting, preconnection state, reconnect, origin/revision loop suppression; table-state adapter optional, not required. | ~2,800 added incl tests/docs |
| 15  | M    | `deephaven.ui` + e2e + gallery **(deferred)** | Element check, `tests/sonar.spec.ts`, example gallery, docs index; user-owned, only if and when needed                                                                                                                                 | 500    |
| 16  | M    | Agent surface                       | `describe()`, `validate()` lints + panel ⚠ badge, `estimate()`, `sample()`, `sn.schema()`, `AGENTS.md` + skill, determinism + `seed`, `data-testid`, `window.__sonar` debug handle                                                  | 800    |
| 17  | M    | Headless render                     | `sn.render(f, path, width, height, pick=None)` via Playwright + headless Chromium (SwiftShader WebGPU), `to_png` fallback, Docker image, CI smoke                                                                                    | 600    |
| 18  | A    | Statistical marks                   | errorbar, band, tick; quantile/density/ecdf transforms; `box`, `violin`, `strip`, `ecdf`                                                                                                                                             | 800    |
| 19  | A    | Bar family                          | stack/normalize/wiggle, dodge, jitter, `waterfall`, `funnel`, `timeline`                                                                                                                                                             | 600    |
| 20  | A    | Text placement + arrows             | Extend PR10 GPU text with anchors, offsets, rotation, cell labels and `arrow`; retain no public label-count cap                                                                                                                     | 600    |
| 21  | A    | Axes v2                             | `scale_mode`, `reversed`, `aspect`, `tick_format/values`, minor ticks, manual breaks                                                                                                                                                 | 600    |
| 22  | A    | Facets + layout grammar             | `facet`, `grid`, `inset`, `marginal`, `splom`                                                                                                                                                                                        | 800    |
| 23  | A    | Scatter density                     | 2D-bin pyramid, raster mark, `eq_hist`, colorbar brushing, `density_heatmap`/`density_contour`, `hexbin`                                                                                                                             | 800    |
| 24  | A    | OHLC timeframes                     | `timeframes` transform, level pick by zoom/button                                                                                                                                                                                    | 400    |
| 25  | A    | Polar / ternary / arc               | coords, `arc` mark, `pie`, `*_polar`, `scatter_ternary`, `bar_polar`                                                                                                                                                                 | 800    |
| 26  | A    | Hierarchy                           | `rollup` transform, treemap/sunburst/icicle layouts, `drilldown`, breadcrumb                                                                                                                                                         | 800    |
| 27  | A    | Pivot charts                        | `sn.pivot` aggregations per depth, totals, `kind` mappings, `from_pivot` adapter, hierarchy sources (`RollupTable`/`TreeTable`)                                                                                                      | 700    |
| 28  | A    | Advanced selection                  | Lasso, multi-brush, client-side selection state and select/deselect callbacks; no selection/view input tables                                                                                                                         | 400    |
| 29  | A    | Drawing tools                       | Tools, magnet, drawing rows in `state`, persistence, draw events                                                                                                                                                                     | 800    |
| 30  | A    | Geo                                 | `geojson=` assets, earcut, projections, `polygon`, `choropleth`, `scatter_geo`, `line_geo`                                                                                                                                           | 800    |
| 31  | A    | Graphs                              | `link`/`vector` marks, force/sankey/chord/dendrogram layouts (CPU), `sankey`, `network`, `quiver`                                                                                                                                    | 800    |
| 32  | A    | Rasters                             | `image`, `raster`, `contour` (marching squares), `voronoi`, `imshow`, `image_asset`                                                                                                                                                  | 800    |
| 33  | A    | 3D                                  | `cartesian3d`, camera, lighting, `scatter_3d`, `line_3d`, `surface`, `mesh`                                                                                                                                                          | 800    |
| 34  | A    | Styling v2                          | Per-row symbol/width/dash/stroke/fill/pattern/gradient/z, conditional encoding                                                                                                                                                       | 700    |
| 35  | A    | Calendar coords + indicator         | `calendar_heatmap`, `indicator`                                                                                                                                                                                                      | 400    |
| 36  | A    | Accessibility                       | ARIA, keyboard navigation, high-contrast, "open as table" everywhere                                                                                                                                                                 | 500    |
| 37  | A    | Range slider, touch, auto budget    | Overview/detail slider, pinch/pan, keyboard pan/zoom, spike lines, `budget="auto"` degradation                                                                                                                                       | 700    |
| 38  | A    | SVG export                          | Vector export ≤ 100k marks, print CSS                                                                                                                                                                                                | 500    |
| 39  | A    | WebGL2 backend                      | GLSL generation, capability table, gallery on WebGL2                                                                                                                                                                                 | 800    |
| 40  | A    | Streaming semantics                 | Pause = `snapshot()` + catch-up, `replay_scrub`, blink `decay`, `stale_after`, `latency_from` HUD/legend, `legend_stats_scope="visible"`                                                                                             | 700    |
| 41  | A    | Vector columns + sparklines         | `ungroup` sources, `sn.sparklines` grid, `sn.state_timeline` run-length transform, `hover_table=` lazy join                                                                                                                          | 600    |
| 42  | P    | Plotting worker split               | Render worker, `OffscreenCanvas`, owned typed-batch message protocol; move Sonar-owned work off the main thread without moving/replacing native JS API ingestion                                                                 | 800    |
| 44  | P    | Arena v2                            | Slabs, compaction, VRAM budget, `shifted`                                                                                                                                                                                            | 600    |
| 45  | P    | Compute LOD                         | M4 + density shaders, per-frame level choice, `eq_hist` on GPU                                                                                                                                                                      | 600    |
| 46  | P    | GPU text                            | MSDF atlas, instanced glyphs, label placement shader                                                                                                                                                                                 | 800    |
| 47  | P    | Page-level plotting sharing         | Shared GPU device and plotting-owned resources across figures, `dashboard_50`; no custom shared transport channel                                                                                                                   | 400    |

## Out of scope

- Underlying data delivery infrastructure: custom Flight/Barrage/Arrow-wire clients, authentication/session/ticket/channel replacements, native JS API or engine forks/patches, private-internal bypasses, and upstream bulk-read/shift-exposure work. Native table materialization, decoding and per-cell lookup implementation are external limits, not Sonar repair projects. These are excluded from the PR stack and acceptance checklist, not queued for later implementation.
- Guaranteed end-to-end startup, source-to-display latency or full-resolution ticking throughput that requires controlling those external components. Continue measuring and disclosing them; do not weaken correctness or report blocked targets as achieved. Supported-API setup and chart-side transforms/downsampling/LOD remain in scope.
- Raster tile basemaps and map label datasets
- Rasterization outside a browser engine (headless Chromium is in scope)
- Non-Deephaven data sources
- Pixel-identical replication of any library's default styling
- Smooth tweening of mark positions between ticks
- Chart Builder integration and a JS-only figure builder (the spec contract leaves them possible)
- Groovy or other non-Python producers (the spec contract leaves them possible)
- UI event, hover, selection and view tables (`events_table()`, `hover_table()`, `selection()`, `view_table()`, `visible_table()`), table-driven `sn.when`, shared or externally supplied `state` tables, and `editable=True` drag-writes to `InputTable` sources: applications can use callbacks and create tables only when needed. The `hover_table=` tooltip-enrichment kwarg and drawing tables remain in scope.
- Window, cumulative-sum and regression transforms: compute them with `update_by` on the source table
- Frame animation (`animation_frame`): data already ticks; `replay_scrub` covers replay
- Double-float `f64` shader math and GPU sorting for `Ord`: revisit if a precision or ordering case appears
- GPU force layouts, label collision, `volume` and `isosurface` marks
- `parallel_coordinates` / `parallel_categories`
- A `ui.table` sparkline column renderer (belongs in the `ui` plugin)

## Done when

- [x] (PR 1) `sn.line(t, x, y, by)` on a ticking table yields `marks`/`keys` that tick without Python listeners; a test asserts no listener registration.
- [x] (PR 1) A figure with 6 layers, 3 panes and 5 supplied LOD levels exports exactly two tables; a test asserts the count. Actual LOD generation remains PR 13.
- [x] (PR 1) `python tools/gen_charts.py --check` passes; `mypy --strict` and the ruff limits pass; every initial M chart shortcut has a golden spec + schema fixture. Tox passes on Python 3.10 and 3.12.
- [x] (PR 1) `sn.from_spec(f.spec, f.tables)` preserves the spec and table rows; `f.spec` validates against the JSON Schema; implemented creation-time errors raise coded `ValueError`. Visual equivalence requires the later renderer.
- [x] (PR 1) pandas DataFrame, pyarrow Table, dict/list and equivalent engine inputs produce consistent spec/table outputs; NumPy and Arrow-conversion protocol inputs work; a `PartitionedTable` by `Sym` produces one group per constituent.
- [x] (PR 1) `(a + b) / c` produces one spec with two panes and three layers and reuses the source tables.
- [x] (PR 2) `MarkArena` applies added/modified/removed and simultaneous shifts; complete 10k-row add/modify/remove batches plus dirty-range output apply under 50 ms each in Jest benchmarks. Physical keys at magnitude 2⁵³ or above fail loudly; semantic int64 ids remain exact.
- [x] (PR 2) A real sorted ticking source keeps arena slots (future selection handles) stable through modifications, insertion-induced native shifts, and removal. A real filtered-source swap retains unchanged slots and produces zero unchanged channel writes. Selection UI and GPU uploads remain PRs 7/8 and 3.
- [x] (PR 2) `transport/jsapi/` passes the reusable `DeltaSource` conformance suite, including shift-only updates. Keep the model contract transport-independent; implementing another transport is not required.
- [ ] (PR 3) Plotting-path target: 200 groups × 50k resident points at 60 fps with delivered typed batches representing 10k rows/s; report native delivery separately. `--sn-grid-color` change recolors next frame; labels use the user's timezone. This is not equivalent to passing the historical end-to-end workload.
- (PR 3 validation) CSS invalidation and exact-nanosecond timezone formatting pass tests. Headless Chromium exposes SwiftShader even with hardware requested; PR4 found native Metal in headed Chrome. 10M/60fps remains unverified. A prior 1M-row software run measured 0.061 fps; the opt-in hardware gate rejects software adapters before allocating the workload.
- (PR 3 scope) Actual renderer/browser implementation is about 2,100 production lines, excluding tests; the original 800-line estimate was too low. The installed widget was verified against a real server with line/scatter charts and ticking autorange.
- [x] (PR 3) Browser without WebGPU shows `WEBGPU_UNAVAILABLE`.
- [x] (PR 3) Two figures share one `GPUDevice` request (unit tested); real browser rendering and one device-loss recovery pass; the renderer module imports nothing from `window` or `document` (lint rule).
- [ ] (PR 6) `Sym=AAPL` has the same color in a line layer and an ohlc layer; colors survive a filter swap and a reload.
- [ ] (PR 4) Plotting-path target: 10M resident rows/200 groups with delivered batches representing 100k rows/s reports ≥ 60 fps and CPU frame work ≤ 4 ms on an M1-class laptop; measure arena application and upload separately. CI comparison fails on 20% regression. Historical native `line_by` 100k-row/s and `scatter_1m` <500 ms end-to-end certification remains unmet and is deferred where external delivery blocks it; existing `--assert-targets` checks retain their original meaning, not plotting-only certification.
- [x] (PR 4 implementation) Real two-table benchmarks, completed-frame and optional GPU timestamps, stage/interaction diagnostics, HUD, exact hardware-target guards, and 20% comparison tests are implemented. Browser tests compare repeated circular rolling geometry with fresh-buffer pixels.
- (PR 4 measured limit) Apple M1 Max (Metal), 1M rows/40 groups/10k rows/s/concurrent zoom: approximately 44-50 completed fps, 4-5 ms GPU, 0.75-0.9 ms CPU frame mean, ~200–370 ms update stalls, ~25-26 s first load. A 250 ms subscription interval fell to ~2.5 fps; the default remains 1000 ms. The user chose to finish PR4 with these targets explicitly unmet rather than move shift-aware/off-thread transport into this PR.
- (PR 4 startup gate) The exact static 1M-row/single-group native scatter scenario reached ~77 fps during zoom but took 20.4 s to first paint. Its `--assert-targets` run correctly failed the 500 ms threshold; 10M/200-group/100k ticking hardware acceptance is still unverified.
- [ ] (PR 5) `sn.bar(t, x="Sym", y="Vol", by="Side", barmode="stack")` renders with a categorical axis that reorders when `category_order="value"` and the data ticks; `sn.bar(t, x="Vol", y="Sym")` renders horizontally.
- [x] (PR 6) `color_map=` given as a ticking input table recolors groups when a row is added, including a group that first appears afterwards.
- [ ] (PR 6) ``color="Sym == `SPY` ? `red` : null"`` colors one group red and the rest from the palette; ``f.update_groups("Sym.startsWith(`A`)", color="red")`` recolors matching groups without a `FIGURE` resend.
- [ ] (PR 6) `f.update_layers(color="Side")` on a figure without a color channel re-exports tables once and renders the new channel.
- [ ] (PR 5) Every M shortcut renders in the gallery; histogram and heatmap tick with the source.
- (PR 5 implementation) All eight M shortcuts plus generic rect/rule render in the real-WebGPU fixture suite, including exact pixel checks, horizontal bars, step/spline paths, and ticking updates. Live engine tests cover category reordering, signed stacking, histogram bin changes, and fractional heatmap averages. Gallery integration remains PR15. Small installed-widget smoke runs cover `ohlc_stream`, `heatmap_tick`, `histogram_tick`, and `bar_tick`; these software-GPU checks are functional evidence, not new hardware performance claims.
- [ ] (PR 6) `color="Pnl"` continuous + `size="Qty"` + `symbol_map=` renders with a colorbar; `class_names={"tooltip": …}` applies.
- (PR 6 implementation) Generated styling kwargs, engine formulas, continuous/categorical/identity color, size/opacity, ordered group rules, live Table maps, group symbols/width/dash, numeric colorbars and active axes/colorbar CSS classes are implemented. Styling remains optional: no unused map joins or row-style allocation, no extra subscriptions, dirty-row uploads, uniform-only domain changes, cached CSS decoding and lazy SVG masks. The 800-line estimate was too low; generated constructors and focused modules preserve readability instead.
- (PR 6 validation/scope) Engine tests cover future-group map changes, formula/literal rewiring, group constants, aggregate-style ambiguity and duplicate-aware empirical CDFs. GPU tests cover exact color/alpha/size pixels, symbol shapes/SVG masks, dash gaps, keys-only overrides and CSS-variable recoloring. Default semantic palette identity is tested across dictionary order/recreation and group uniforms. `update_groups` is immutable: predicates are installed when constructing the new figure; subsequent engine/map ticks need no `FIGURE` resend. In-place commands to an existing displayed widget remain unsupported. Tooltip/legend class application awaits PR7; their options are preserved. Numeric styles use float32, SVG masks are 64px, and dash phase restarts per segment. Small installed `styling_tick` checks are software-GPU functional evidence, not hardware acceptance.
- [x] (PR 6a) Unified `style_map=Table` joins multiple compatible outputs once on original typed `by` keys. Live tests cover simultaneous updates, multi-column keys, future groups, deletion/null fallback, rule precedence, immutable replacement/removal, empty maps and duplicate/type/conflict errors.
- [x] (PR 6a) Generated `by_style` selects automatic channels, defaulting to color; `[]` disables automatic styling without changing traces. Semantic-identity assignments survive dictionary reordering, filtering/reappearance and recreation; explicit styles/maps/sequences/defaults take precedence. Finite palettes may repeat.
- [x] (PR 6a) `keys` exports only the union of requested style fields across layers; plain/automatic styles add no fields or row-style payloads. Sparse specs round-trip and older PR6 full-style specs remain supported.
- (PR 6a validation) 53 Python tests pass on 3.10 and 3.12 with strict mypy, Ruff and generator checks; 90 JS tests and 37 GPU browser tests pass (one optional performance test skipped), plus source/fixture types and ESLint. All five README Python examples run independently; the new example uses non-overlapping group bands. Built/reinstalled `group_style_tick` runs real marks/keys ticks and group symbols without errors. Its small SwiftShader run is functional validation, not hardware performance certification.
- [x] (PR 7) Indexed hover at 1M points resolves under 1 ms p95 after activation; `x_unified` lists visible groups; 500-group legend searches and virtualizes; `legend_stats=["last"]` ticks.
- (PR 7 implementation) Lazy integer GPU picking reuses visible shaders/storage and copies one ID pixel; indexed x/x_unified hover builds in bounded asynchronous chunks and refreshes changed x/group data. DOM tooltips/templates/crosshairs, last labels, docked legends, stable toggle/isolation/highlighting/search/windowing, sparse engine-computed statistics and execution-context callbacks use the existing two tables and one widget stream. Tooltip/legend CSS classes from PR6 now attach. Selection/persistence/toolbar remain PR8.
- (PR 7 performance scope) The 1M-row, two-trace full indexed-hit test measures payload decoding below 1 ms p95 (about 0.04 ms in the local run), not GPU readback or DOM rendering. `pick_ms` measures GPU pick/readback; `hover_legend` records installed-widget ticking/hover/zoom overhead and activation costs. Software GPU runs are functional evidence, not hardware acceptance. Line/area raster hits identify segment-start rows; x hover returns one mark per trace. The 800-line estimate again understates the completed scope.
- (PR 7 validation) Python 3.10/3.12 each pass 57 tests, strict mypy, Ruff and generator checks. JS unit coverage includes complete million-row hit lookup, exact integer bracketing, index cancellation, callback acknowledgements and legend windowing/activation. GPU browser tests cover pixel IDs, visibility, ticking unified hover, callback cancellation, 500-group search, preserved error recovery and navigation. Source/fixture types and ESLint pass. All six README examples execute independently. Built/reinstalled `hover_legend` runs actual marks/keys deltas and unified hover with no errors; the small 20-group SwiftShader run records about 0.53 ms hover-lookup p95, not a hardware rendering-rate claim.
- [x] (PR 7 legend refinement) Horizontal top/bottom legends, measured legend/colorbar/last-label lanes, responsive CSS/fonts, configurable `legend_highlight` and `legend_dim_opacity`. Pixel tests verify disabled highlighting and 0.3/0.8 opacity multipliers; browser tests verify no right-legend/last-label overlap after large-font resizing and scrolling/search/toggling at 500 traces in both horizontal positions. Measurement updates coalesce and preserve GPU buffers/subscriptions.
- (PR 7 refinement validation) Python 3.10/3.12 each pass 58 tests, strict mypy, Ruff and generator checks; 100 JS unit tests and 16 focused GPU/browser tests pass, plus source/fixture types and ESLint.
- (PR 7 compact labels/colors) 109 JS tests and 51 GPU/browser tests pass (one optional performance case skipped). Tests cover content-sized short labels, ellipsized long-name hover titles, distinct consecutive GPU/legend colors, hide/remove compaction and persistent assignments without geometry uploads. The long-name README example executes with 300 marks/3 groups; Python option validation, strict mypy and Ruff pass. Built/reinstalled.
- [x] (PR 8) Axis drag zooms one axis; box select dims and delivers `on_select`; PNG downloads; saved dashboard panel views restore through the host's JSON dehydration/hydration contract. GPU browser checks cover semantic selection/recycled slots, box/axis zoom, Escape, double-click, context hit targeting, exports and view restoration; installed-IDE smoke verifies the real controls and download. Unsaved IDE panels are not made persistent by the plugin.
- [x] (PR 8) `max_fps=10` caps redraws; `render_on="interval:250ms"` coalesces ticks. Frame caps and interval coalescing are tested independently under 5 ms input ticks. Presets gate selection/picking/navigation; explicit feature overrides remain supported.
- [ ] (PR 8 original performance target, unmet) `interactive="static"` on `line_by` halves `gpu_ms/frame` versus `"full"`. The pick pass is already lazy, so disabling interaction does not halve an otherwise identical visible render pass. No 50% GPU saving is claimed; measure interaction CPU/resource overhead separately.
- (PR 8 implementation) Selection storage is lazy and uses the existing packed style binding, not another storage binding or subscription. Navigation changes uniforms; view/legend state uses host `panelState`, never data rows or a state table. PNG includes current visible chrome, not arbitrary CSS screenshots. Follow/range controls remain PR11 and the host table fallback remains PR36.
- (PR 8 native smoke) M1 Max/Metal, Chromium 147/server 42.7: 10k rolling rows, 10 groups, 1k source rows/s, 100 ms subscriptions, concurrent wheel input: 291.5 ms model-to-first-completed-frame, 81.3 completed fps, zero long tasks over 3 s. This small-workload integration check is not a new 1M-row performance claim.
- [x] (PR 9) `((a | b) / (c + d)) / e` renders four panes/five layers with shared x in each `/`; broadcasting a generic x-only `rule` over `(price / volume)` draws it in both panes. The `vline` convenience constructor belongs to PR10.
- [x] (PR 9) Three right-side y axes stack outward; axis drag zooms only its own layers; a top time x axis carrying calendar metadata coexists with a linear bottom x; a pane with 40 axes and a layer with 40 channels render. Actual calendar session transforms remain PR12.
- [x] (PR 9) `sn.scatter(t, x="Px", y="Ts")` plots time on y with full precision; `(a / b) + (c | d)` superimposes without error.
- (PR 9 implementation) One canvas/model/arena and the existing marks/keys subscriptions serve weighted recursive panes, positioned insets, shared live bounds, pane-local hover/selection/navigation and scoped saved axes. Compatible shared scales retain pane-local sides/formatting and aligned plot edges. Different rectangles remain separate panes in Python overlays.
- (PR 9 implementation adjustment) Existing per-draw transform uniforms already avoid any axis-array cap. A new axis storage buffer would consume a storage binding without being necessary for arbitrary named axes; it was not added. The original 800-line estimate was too low for the layout, interaction and verification scope.
- (PR 9 validation) 30 focused JS unit tests and eight real-WebGPU browser cases pass, plus source/fixture types, strict Python typing, generator and lint checks. The foundation suite passed all 14 tests; the additional positioned-overlay assertion passes independently. The million-row unified-hit lookup measures about 0.107 ms p95, not DOM hover latency. Built/reinstalled `layout_tick` runs four panes/five layers with actual engine deltas on M1 Max/Metal without errors; this small 2k-source-row, 200-row/s smoke run is functional evidence, not large-data performance certification.
- (PR 9 presentation refinement) Pane-local measured tick density, concise default number/time labels, opaque themed inset tiles and borders, occluded GPU marks/picking/chrome, corrected legend subgrid padding, two-line docked names and meaningful ungrouped labels are implemented. Exact hover values and explicit tick formats remain unchanged. Label wrapping caches only current names and adds no data work/subscriptions; ordinary non-inset GPU draws retain their existing path. 44 focused unit tests and 13 WebGPU/browser cases pass, including light/dark screenshots, narrow-pane non-overlap, hidden underlying mark pixels/picking and PNG legends. Source/fixture types, ESLint and build/reinstall pass.
- [x] (PR 10) `sn.hline(100)` and a 10k-row ticking annotation table both render; click delivers the row.
- (PR 10 implementation) Literal annotations and engine-filtered mixed-kind annotation tables use the existing marks/keys pipeline. Ticking kind changes retain source row IDs; empty compatible kinds remain wired without more subscriptions. GPU text quads reuse packed style storage and the visible/picking/export shader, with browser-shaped multiline coverage cached per live string/font. Coordinate-only ticks and navigation do not repack text; membership, text and font changes rebuild bounded per-layer label storage. Actual device budgets are checked; rich placement/rotation/arrows remain PR20.
- (PR 10 validation) Five engine tests, 25 focused JS unit tests and seven WebGPU/browser cases pass, including exact int64 coordinates, temporal inference, null/live text, kind transitions, layout broadcast, click dispatch with hover off, PNG text, 10k ticking rows and existing rule/rect regressions. Source/fixture types, strict mypy, Ruff, generator checks and ESLint pass. Built/reinstalled; installed M1 Max/Metal `annotation_tick` smoke runs 10k rolling rows at 1k source rows/s plus `sn.hline(100)`, with no errors, ~776 ms first completed paint and ~78.9 completed fps over three seconds of concurrent zoom. This is bounded integration evidence, not large-data performance certification.
- [x] (PR 11) `follow=True, window="PT2H"` tracks the greatest live nonannotation coordinate; pan pauses only the viewport; ⏵ resumes. Core duration normalization, exact time/numeric spans, range buttons, shared axes and saved windows have targeted engine/unit/WebGPU coverage.
- (PR 11 implementation) Core ISO duration normalization produces exact language-neutral spans, including whole-day LocalDate units. Nonannotation cached extrema drive live-edge navigation; pan/zoom and pause retain ingestion and change only viewport state. Toolbar controls deduplicate shared axes, preserve other axes on resume and persist selected windows/pause through panel state. `fit` and `expand` are implemented; ambiguous progressive autorange and snapshot/replay semantics are not included. Marks/keys transport and source retention remain unchanged.
- (PR 11 validation) Three targeted engine tests, 43 focused JS unit tests and 13 WebGPU/browser controls/streaming cases pass, plus source/fixture types, strict mypy, Ruff, generator and ESLint checks. Built/reinstalled; installed M1 Max/Metal `streaming_tick` smoke runs 10k rolling rows/20 groups at 1k source rows/s, alternating follow and wheel-pause periods for three seconds: ~298 ms first completed paint, ~45.7 completed fps across both phases, ~11.6 ms p95 input-to-completion, three resumes, zero errors/long tasks. Following is data-driven rather than continuously animated; this small-workload smoke is not large-data performance certification.
- [x] (PR 12) Calendar figure shows no weekend gap; session shading matches core open intervals; ticks, crosshair, hover/click and select/relayout values retain wall-clock time.
- (PR 12 implementation) Registered core calendars own business-time projection, DST, holidays, split sessions and early closes. A finite, exact inverse schedule travels once through existing keys, with raw wall-clock companions in marks; no extra subscriptions, Python row callbacks or per-tick metadata expansion. Calendar windows count business time. Named x/y axes, shared panes, endpoint/annotation projection, source-backed updates and imported-transport safety are covered. Only absolute Instant/ZonedDateTime coordinates are supported. The original 550-line estimate was too low: about 1,530 added lines including tests, benchmark and documentation.
- (PR 12 validation) Four calendar engine tests and 14 foundation tests pass, along with 45 focused JS tests, 20 real-WebGPU calendar/streaming/layout browser cases, source/fixture types, strict mypy, Ruff, generator and ESLint checks. The exact README registration example executes successfully. One pre-existing contract test still constructs a text mark without its required x/y coordinates; unrelated source/test files are unchanged. Built/reinstalled; installed M1 Max/Metal `calendar_tick` smoke uses 10k rolling rows/20 groups at 1k source rows/s for three seconds: ~349 ms first completed paint, ~46.0 completed fps across follow and wheel-pause phases, ~12.6 ms p95 input-to-completion, three resumes, zero errors/long tasks. This is bounded integration evidence, not large-data performance certification.
- [ ] (PR 13) 50M-row line opens at a bounded coarse level and refines to level 0 under budget; a bar layer downsamples by `sum`; levels extend as the table grows; `zoom_lod` holds 60 fps through every level.
- (PR 13 implementation) Connection-owned virtual pyramids preserve the raw source figure/roundtrip tables while exporting augmented bucket channels and global summaries through the existing marks/keys boundary. M4 retains source identities and one gap representative per bucket; sum uses stable collision-checked group/bucket IDs, including exact integer heights. Existing native replacement snapshots preserve manual viewport state. Core Java byte-array widget messages are normalized before JSON decoding; no additional per-layer subscriptions or Python data callbacks were introduced. The original 650-line estimate was too low for the transport lifecycle, bounded lazy aggregation, contracts and verification.
- (PR 13 measurement) A real 50M-row rolling source, one group, configured 1k source rows/s, 5k raw budget and 45-second native M1 Max/Metal run observed levels `[0, 3, 9, 10]`, including raw refinement. Overall completed throughput was 80.4 fps; each observed level reached 79.4-81.3 fps. Maximum resident rows were 4,100 (raw maximum four), with no errors. Global and M4 extrema are sharded in the engine; range refinement retains one lazy sorted source view. Model first paint was 187 ms, but assignment-to-completion took 30.5 s including server-side setup. Two long tasks (maximum 118 ms) and a 108 ms maximum animation-frame gap still fail the strict uninterrupted-60-fps gate: acceptance remains unchecked. This is not a claim that every virtual level was exercised or that 1k marks/s reached the client. Implementation, tests, benchmark and documentation add approximately 2,500 lines.
- [x] (PR 14) Two figures with `link="a"` zoom and crosshair together; a third without `link` is unaffected; a calendar figure and a non-calendar figure linked on `x` agree on wall-clock range. Implemented client-only: a page-level `LinkBus` with a leader model (last locally navigated figure publishes; receivers never echo), retained ranges for late joiners, wall-clock range/hover exchange so calendar axes convert exactly, mirrored crosshairs and `by`-value group highlight. No tables, subscriptions or server messages are added. Covered by `LinkBus.test.ts` and `renderer-tests/linking.spec.ts`.
- [x] (PR 14a) `filter_by`/`required_filter_by` figures accept dashboard input filters and Linker links without dh.ui; required filters gate the figure with a visible waiting/rejected status; `sn.view(figure, on_change)` drives range, hidden groups, legend search, filters and reset on every connected client and receives per-client changes.
- (PR 14a implementation) Each connection owns its filter values and rebuilds only its own `marks`/`keys` exports from engine-side `where` filters; a TABLES message swaps the subscription in place, keeping widget, controller, GPU device and zoom state, with at most one pending replacement so steady state stays at two subscriptions. LOD layout comes from the unfiltered source. The chart registers as a Linker target (link point picker per filterable column, links override input filters, unlinking falls back) but is not a link source. View actions are revision-stamped and replayed to late joiners; clients report `api`/`user`-origin changes, debounced, only when controlled. Integer range bounds travel as exact decimal strings and convert to each axis's origin type. Filter columns are not added as `by` partitions. The optional lifecycle hook and table-state adapter are deferred.
- (PR 14a validation) tox 97 tests (mypy strict, ruff, generated-API check), Jest 199, renderer suite 116 passed/1 skipped including `viewControl.spec.ts`. On a real server: required-filter gating, an input filter, a Linker link from a renamed source column (double-click selection; links win over a later input change), and `set_filters`/`set_range`/`set_hidden`/`reset` with `on_change` reports, with no browser errors.
- [ ] (PR 15, deferred) Figure renders inside `ui.panel` and standalone; e2e covers render, tick, click, legend, CSS override.
- [ ] (PR 15, deferred) e2e asserts one widget stream and two table subscriptions per figure across the whole gallery.
- [ ] (PR 16) `describe()` on the price/volume example lists 2 panes, 4 axes, 5 layers, group names and row counts; every warning code has a fixture that triggers it and one that does not; `sn.schema()` matches the generated functions.
- [ ] (PR 16) Rendering the gallery twice yields byte-identical PNGs; `data-testid` selectors drive legend toggle and axis zoom in e2e.
- [ ] (PR 17) `sn.render(f, "out.png")` works in CI with no browser session; `sn.render(f, pick=(400, 300))` returns the group under that pixel; `to_png()` falls back to it.
- [ ] (PR 18) `box`, `violin`, `ecdf` match dx output on a fixed dataset within tolerance.
- [ ] (PR 19) Stacked, normalized and wiggle stacks tick correctly with group add/remove.
- [ ] (PR 21) `scale_mode="percent"` rebases to the left edge on every relayout.
- [ ] (PR 22) 200 facets appear and disappear with the facet column.
- [ ] (PR 23) `scatter_density_50m` plots delivered density/LOD data within 2 s; report source aggregation and native delivery separately, without claiming 50M raw rows were transferred within that budget. Colorbar brushing filters visible points.
- [ ] (PR 24) OHLC switches 1m → 1h on zoom with a single filter swap.
- [ ] (PR 26) Treemap from a `rollup` drills down and back via breadcrumb.
- [ ] (PR 27) `sn.pivot(t, rows=["Desk", "Strategy"], columns="Month", values="Pnl")` renders grouped bars that drill from Desk to Strategy and tick; `kind="heatmap"` renders the same data as a matrix; `from_pivot` on a Core+ pivot matches `sn.pivot` on its source.
- [ ] (PR 28) Lasso and multi-brush selections persist through ticks, emit select/deselect callbacks, and create no selection or view input tables.
- [ ] (PR 29) A drawn trend line persists across reload and appears in `Figure.drawings`.
- [ ] (PR 29) A drawing-free figure creates no drawing input table, including after opening the toolbar or reading empty `drawings`; first create/restore allocates it once, and figure close releases ownership.
- [ ] (PR 40) ⏸ freezes the chart while the source ticks; ⏵ catches up with no missing rows; a blink source fades prints over `decay`; `latency_from` reports observed source-to-display latency, separating delivery from plotting cost. No <100 ms end-to-end guarantee over the native API.
- [ ] (PR 41) `sn.line` on a `group_by` output renders one line per row; `sn.sparklines` with 1,000 rows renders at 60 fps; `state_timeline` ticks as states change; `hover_table=` shows a joined column without widening `marks`.
- [ ] (PR 30) World choropleth, 250 regions, ticks at 10 Hz; geometry uploads once.
- [ ] (PR 31) 10⁴-node force graph lays out under 2 s on the CPU.
- [ ] (PR 33) 1M-point `scatter_3d` orbits at 60 fps.
- [ ] (PR 34) Per-row symbol/width/stroke/opacity columns render 1M points at 60 fps.
- [ ] (PR 36) Legend and toolbar operate by keyboard; axe-core reports no critical issues.
- [ ] (PR 37) With `budget="auto"` and a forced 4 ms budget, the chart drops AA then the pick pass and restores both when load falls.
- [ ] (PR 39) M gallery passes on WebGL2 with flagged features disabled.
- [ ] (PR 42) Sonar-owned main-thread plotting work under 2 ms/frame with delivered batches representing 100k rows/s; native API extraction/materialization stays separately measured and is not covered by this budget.
- [ ] (PR 7a) Account for model creation through the first GPU-completed frame; compare identical native 1M-row static and ticking workloads before/after. Optimize Sonar-owned indexing/storage and supported-API setup without weakening identity/shift/null correctness; attribute external API costs separately. First measured static improvement: 18.61 s -> 8.71 s (M1 Max, Chromium 147, server 42.7); timeline/profiling, first-snapshot indexing and immutable full-range subscriptions implemented. Repeat: 8.72 s; ticking 1M/40 groups/10k source rows/s: 19.98 s startup and 44.8 completed fps. The former low-single-digit end-to-end goal is unmet and deferred, not an obligation to replace transport. Remaining internal optimizations stay in scope.
- [ ] (PR 44) 24 h of `churn` holds VRAM within 1.3× live data.
- [ ] (PR 45) 100M points in VRAM render at 60 fps at any zoom with M4 computed per frame.
- [ ] (PR 46) 10⁶ labels placed without overlap at 60 fps.
- [ ] (PR 47) `dashboard_50` holds 60 fps on one device.
