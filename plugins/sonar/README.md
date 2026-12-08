# Sonar

Deephaven-native WebGPU plotting. Python constructs versioned figure specifications
and two ticking transport tables; the JavaScript plugin renders recursive multi-pane
Cartesian **line, scatter, bar, area, rect/heatmap, histogram, OHLC/candlestick
and rule** charts plus reference lines, bands and text annotations from their deltas. Requires Python 3.10
or newer and a WebGPU-capable browser. Line/area M4 and continuous bar-sum LOD
are generated lazily in the engine. Further reducers, marks and richer interaction
remain later work in the [Sonar plan](../../plans/sonar.md).

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

prices = time_table("PT0.1s").update(["Price=100 + sin(ii / 10.0)", "Volume=ii % 100"])
figure = sn.line(prices, x="Timestamp", y="Price")
marks, keys = figure.tables["marks"], figure.tables["keys"]
restored = sn.from_spec(figure.spec, figure.tables)
```

## Construction

- Shortcuts: `line`, `scatter`, `bar`, `area`, `ohlc`, `candlestick`,
  `histogram`, `heatmap`. Mark-specific engine transforms tick with their source.
- Generic: `sn.mark(source, "custom", channels={"x": "Ts", "radius": "Radius"})`.
- Sources: Deephaven `Table` and `PartitionedTable`, pandas, Arrow, objects
  exposing `to_arrow()` (including Polars), NumPy with `columns=`, dicts of
  sequences, and lists of records. Partitioned keys automatically join `by`.
- `+` / `sn.layer`: overlay; `/` / `sn.stack`: vertical composition;
  `|` / `sn.beside`: horizontal composition. Arbitrary nesting is represented
  and weighted nesting render on one canvas. Pane overlays broadcast over
  trees; incompatible shapes/coordinate systems superimpose.
- `update`, `update_axes`, `update_layers`, and `update_panes` return new values.
  Layer selectors accept an index, mark name, or predicate over a `Layer`.
  `update_layers(kind="line", y="OtherColumn")` rewires source columns.
- Axis configuration: `x_axis=sn.axis(...)`, `y_axis="volume"` and
  `update(axes={"volume": {"side": "right"}})`. Named axes render on any side;
  compatible shared axes navigate together. Business calendars and streaming
  viewport controls are implemented below.
- Styling channels, group maps and ordered group rules are implemented below.
  Hover, legend controls and mark/hover/legend callbacks are implemented below.
  Selection, navigation/export tools and saved panel views are implemented below.
- `spec` reads return detached JSON dictionaries. Assigning `figure.spec`
  validates a replacement; use `from_spec` to construct a separate value.
- `close()` is idempotent and releases this figure's exports. Composed and
  restored figures retain their own references. Client disconnect must not
  close a shared figure.

### Layouts and named axes

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

data = (
    time_table("PT0.1s")
    .update(["Price=100 + sin(ii / 10.0)", "Volume=(double)(ii % 100)"])
    .tail(500)
)
price = sn.line(data, "Timestamp", "Price")
points = sn.scatter(data, "Timestamp", "Price", size=2)
volume = sn.bar(data, "Timestamp", "Volume")
dashboard = sn.stack(price + points, volume, heights=[3, 1])
inset = volume.update(rect=[0.6, 0.1, 0.35, 0.35])
with_inset = price + inset
dual_axis = price + sn.bar(data, "Timestamp", "Volume", y_axis="volume").update_axes(
    "volume", side="right"
)
```

- `/` shares compatible x axes by default; `|` keeps axes independent.
  `sn.stack(..., share_x=False)` and `sn.beside(..., share_y=True)` override
  these defaults. Sharing requires the same axis name, type, dtype, range
  calendar and streaming settings. It unions live bounds and links navigation without adding
  subscriptions. Time works on either orientation with exact integer origins.
- `heights=` and `widths=` are positive relative weights.
  `rect=[x, y, width, height]` uses top-left fractions of the figure's available
  layout area, not the parent tile. Different rectangles remain separate
  panes when overlaid, allowing insets.
- Positioned insets have an opaque theme-matched background and subtle border.
  Their full tile (including labels) occludes lower marks, gridlines and axes;
  picking cannot reach hidden marks through the inset. Ordinary superimposed
  trees remain transparent.
- Axis tick density adapts to each pane's pixel size and measured font. Labels
  are thinned rather than overlapped. Default numeric precision follows tick
  spacing; temporal ticks omit repeated date context, displaying it once when
  space permits. Timezones and explicit `tick_format` overrides are preserved;
  hover values retain their full formatting and precision.
- Shared-axis labels appear at the outer edge by default; `show_x="all"` or
  `show_y="all"` draws them in each pane. Axes stack outward on their own side.
  Pane-local side and formatting options remain independent of shared ranges.
- Hover, box selection, wheel/pan and reset target the pane under the pointer;
  overlapping panes resolve in drawing order. An axis drag affects that named
  axis only. Shared-axis range changes propagate, while unshared ranges do not.
- Layouts share one GPU canvas, model, arena and the same two transport
  subscriptions. Axes use per-draw transforms, not a fixed-size GPU axis array;
  there are no public pane, axis or channel-count caps. Device/memory limits
  still apply.

### Streaming viewports

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

data = time_table("PT0.1S").update("Price=100 + sin(ii / 10.0)").tail(500)
live = sn.line(
    data,
    "Timestamp",
    "Price",
    x_axis=sn.axis(
        follow=True,
        window="PT20S",
        range_buttons=["PT10S", "PT20S", "PT1M", "all"],
    ),
    y_axis=sn.axis(autorange="expand"),
)
longer = live.update_axes("x", follow=True, window="PT1M")
```

- `follow=True` anchors the greatest currently delivered coordinate, not the
  last physical row or wall clock. Annotations never move that anchor.
  Windows work on x, y and named axes. Compatible shared axes follow/pause together.
- Temporal windows use Deephaven core duration syntax, such as `"PT2H"` or
  `"P1D"`; numeric `window=100` means 100 coordinate units, **not rows**.
  `LocalDate` windows require whole days. Streaming requires an unfixed
  linear/time axis with a nonannotation coordinate source.
- Pan, wheel zoom, box zoom or axis drag pauses following on the affected axes.
  Data keeps ticking. The pause/resume icon freezes only that axis's viewport;
  resume catches up immediately, retaining its selected window and other axes.
  A window configured without `follow=True` initializes a fixed trailing view
  when the first data arrives.
- Range buttons select a window and resume following. `"all"` fits the
  currently available live data, not discarded history. A configured window
  always offers an `all` button, even without `range_buttons`. Reset/double-click
  restores the figure's configured follow/window settings.
- `autorange="fit"` fits current bounds; `"expand"` retains observed bounds
  until reset or figure replacement. Explicit following windows take precedence.
  A following axis with no fixed window fits the available live data.
- These are client viewport policies: no source filtering, snapshot, retention
  rules, new subscriptions or routine control round trips. Use core `.tail(...)`,
  `deephaven.experimental.time_window` or `update_by` for engine data policies.
  Core `time_window` is wall-clock membership aging, not a latest-data viewport.

#### Two independent x axes

The bottom axis shows time; the top axis shows sample number. Each layer uses
its own x axis, with separate follow/window controls:

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

data = (
    time_table("PT0.1S").update(["Sample=ii", "Price=100 + sin(ii / 10.0)"]).tail(500)
)
by_time = sn.line(
    data,
    "Timestamp",
    "Price",
    color="royalblue",
    x_axis=sn.axis(title="Time", follow=True, window="PT20S"),
)
by_sample = sn.scatter(
    data,
    "Sample",
    "Price",
    x_axis="sample",
    color="tomato",
    size=3,
).update_axes(
    "sample",
    side="top",
    title="Samples",
    follow=True,
    window=200,
    range_buttons=[100, 200, 500],
)
two_x_axes = by_time + by_sample
```

Axis drags and each axis's follow/range buttons act independently. Plot-area
pan/zoom affects both x axes (and y); choosing `all` on one does not reset the other.

### Business calendars

`calendar="USNYSE"` uses that **registered core calendar**; `calendar=True`
uses core's default. Register exchange calendars with
`deephaven.calendar.add_calendar(path)` first. Names are not bundled or
guessed by Sonar; an unregistered name fails explicitly.

This self-contained example registers a simple demonstration calendar (not an
exchange holiday calendar), then plots Friday and Monday without a weekend gap:

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from deephaven import empty_table
from deephaven.calendar import add_calendar
import deephaven.plot.sonar as sn

with TemporaryDirectory() as directory:
    path = Path(directory) / "sonar-demo.calendar"
    path.write_text(
        """<calendar>
<name>SONAR_DEMO</name><timeZone>America/New_York</timeZone>
<firstValidDate>2024-01-01</firstValidDate>
<lastValidDate>2024-12-31</lastValidDate>
<default>
<businessTime><open>09:30</open><close>16:00</close></businessTime>
<weekend>Saturday</weekend><weekend>Sunday</weekend>
</default></calendar>"""
    )
    add_calendar(str(path))

data = empty_table(120).update(
    [
        "Ts=ii < 60 ? parseInstant(`2024-03-08T20:00:00Z`).plusSeconds(ii * 60) "
        ": parseInstant(`2024-03-11T13:30:00Z`).plusSeconds((ii - 60) * 60)",
        "Price=100 + sin(ii / 10.0)",
    ]
)
trading = sn.line(
    data,
    "Ts",
    "Price",
    calendar="SONAR_DEMO",
    session_shading=True,
)
```

- Calendar rules, timezones, holidays, early closes, split sessions and DST
  come from Deephaven core. Only absolute `Instant`/`ZonedDateTime` coordinates
  support business calendars; numeric, LocalDate and LocalTime axes reject them.
  Use `sn.axis(calendar=..., session_shading=True)` for named axes or time on y.
- Closed time occupies zero width. Off-session observations collapse to the
  preceding close; they are **not filtered out**. Exact raw timestamps remain
  available in hover/click values, including observations sharing that position.
- Tick/crosshair labels and select/relayout ranges use wall-clock timestamps.
  Labels respect the host timezone and formatting settings. At a collapsed
  boundary, inverse axis ranges choose the next open; raw mark values remain exact.
- `window="PT1H"` means one **business hour** on that axis, including across
  lunch breaks/weekends. Pan, zoom, range buttons, shared axes and saved views
  use the same business-coordinate navigation.
- Shading alternates open-session bands, including shortened sessions.
  Closed/pre/post-market intervals cannot be shaded as bands because they have
  zero width. Subpixel sessions are omitted from shading when zoomed far out.
  Shading appears in PNG exports as well as the chart.
- Exact business coordinates are calculated inside engine formulas. Raw
  timestamp slots and a finite inverse schedule are carried in the existing
  `marks`/`keys` tables. The full registered calendar's valid schedule is sent
  once, not rebuilt on ticks; very long calendar ranges therefore have a larger
  initial dictionary cost. No Python row callbacks or new subscriptions are used.
  Timestamps must lie within the core calendar's validity range; inverse axis
  padding outside that schedule clamps to its nearest covered session.
- Changing calendars with `update_axes` requires source-backed figures.
  Imported `from_spec` figures retain their original projected coordinates and
  session dictionary; they cannot reproject into a different calendar.

### Marks

```python
from deephaven import empty_table
import deephaven.plot.sonar as sn

data = empty_table(200).update(
    [
        "X=(double)(ii / 2)",
        "Y=2.0 + sin(X / 10.0)",
        "Sym=ii % 2 == 0 ? `A` : `B`",
        "Category=java.lang.String.valueOf(ii % 10)",
        "Open=Y",
        "Close=Y + 0.2",
        "High=Y + 0.5",
        "Low=Y - 0.5",
    ]
)
bars = sn.bar(
    data, "Category", "Y", by="Sym", barmode="relative", category_order="value"
)
distribution = sn.histogram(data, "Y", by="Sym", bins=20, range=[0, 4])
prices = sn.candlestick(data, "X", "Open", "High", "Low", "Close", by="Sym")
cells = sn.heatmap(data, "Category", "Sym", color="Y", agg="avg")
```

- Bars support `group`, `overlay`, `stack`, and signed `relative` stacking.
  A categorical y with numeric x produces horizontal bars. Value-ordered
  categories rank by descending live source totals. Numeric cell widths are
  inferred from minimum distinct spacing; category widths use one category.
- Areas fill to zero or an explicit `y2` channel. Lines/areas support `linear`,
  `hv`, `vh`, `hvh`, and a Catmull-Rom `spline` with 16 pieces per source segment.
  Nulls break paths by default; `connect_gaps=True` skips null observations.
  Areas accept `fill_gradient=["#38bdf800", "#38bdf8"]` with any number of evenly
  spaced CSS color stops. `fill_gradient_direction="up"` (default) runs from the
  baseline to the signal edge; `"down"` reverses it. `"right"`/`"left"` span
  the pane horizontally. Gradient alpha multiplies the mark's existing opacity.
  Stops are GPU storage, not extra per-row columns or subscriptions; PNG and
  picking use the same shader. This is a layer-wide fill, not per-row gradients.
- Histograms use `bins=20` by default, count per `by` group and include the upper
  range edge in the last bin. `range=[low, high]` stabilizes bin edges;
  otherwise finite source extrema determine a ticking range and domain changes
  rebin the data. Constant domains expand by 0.5 on each side.
  `histnorm` accepts `count`, `probability`, `percent`, `density`, or
  `probability density`; `cumulative=True` accumulates bins in x order.
  Add `barmode="stack"` to stack groups within each bin (`relative` is equivalent
  for nonnegative counts). The default/`overlay` keeps zero baselines.
  Normalization is per group before stacking: `probability` sums to one per
  group across bins, not to one per stacked bin.
  Only occupied bins are exported. Empty sources require an explicit range.
  Binning uses doubles; it is not an exact-int64 or temporal histogram.
- Heatmaps aggregate repeated `(by, x, y)` cells with `agg="sum"` (default),
  `avg`, `min`, `max`, or `count`. Omit `color` to count observations.
  Continuous color scales and colorbars are automatic and configurable.
  Sparse cells remain absent, not zero-filled.
- `sn.mark(data, "rect", channels={"x": ..., "x2": ..., "y": ..., "y2": ...})`
  uses explicit corners. A `rule` with only x or y spans the other axis;
  x/y/x2/y2 specify a finite segment.
- OHLC/candlestick autorange includes all four price channels. Grouped rising
  candles share their group's line color; ungrouped rising candles use
  `--sn-positive-color`. Falling candles use `--sn-negative-color`. Explicit
  color styles override direction colors. Doji bodies retain a one-pixel minimum.
- Stacking/binning/cell aggregation runs in the engine, without Python
  listeners. Aggregate rows get engine-owned identities; raw bar/area rows retain
  their source identity. There are still exactly two exported transport tables.
  Optional preprocessing is built only for marks requesting it; line/scatter
  allocate no binning/stacking tables or extra coordinate buffers.

### Annotations

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

data = time_table("PT0.1s").update(["X=(double)ii", "Y=100 + sin(X / 10)"]).tail(500)
annotated = (
    sn.line(data, "X", "Y")
    + sn.band(99.5, 100.5, color="royalblue", opacity=0.1)
    + sn.hline(100, color="tomato", line_dash="dash")
    + sn.vline(20, color="gray")
    + sn.rect(10, 15, 100, 100.5, color="gold", opacity=0.3)
    + sn.text(20, 100.7, "Reference", color="tomato", font_size=14)
    + sn.marker(20, 100, "diamond", color="tomato", size=5)
)


def annotation_clicked(event):
    print(event["row"], event["values"])


notes = data.update(
    [
        "Kind=X % 10 == 0 ? `text` : `marker`",
        "Label=`Sample ` + (long)X",
    ]
)
live_annotations = sn.annotations(
    notes,
    kind="Kind",
    x="X",
    y="Y",
    text="Label",
    hover_data=["Timestamp"],
    on_annotation_click=annotation_clicked,
)
with_live_annotations = sn.line(data, "X", "Y") + live_annotations
```

- Literal constructors return ordinary figures. `+` overlays them or broadcasts
  them over a layout tree. Coordinates are data values; reference lines and
  horizontal bands span the current pane, including after zoom/pan.
  Annotations participate in autorange and are drawn in composition order.
- `sn.annotations(table, kind="marker", ...)` uses one kind; `kind="Kind"`
  maps a string column containing `hline`, `vline`, `rect`, `band`, `text`,
  `marker`, or the generic `rule`. Mixed-kind sources map the union of required
  channels; irrelevant cells may be null. A row's kind may change on ticks.
  Unknown kinds, null kinds and missing required mappings raise engine errors,
  including on later ticks. For kind columns, future compatible kinds are
  wired even when initially empty.
- `by`, `row_id`, `hover_data`, named `x_axis`/`y_axis`, and standard styling
  use the existing mark pipeline. Annotation legend entries are hidden by
  default; `show_legend=True` opts in. `on_annotation_click` delivers the same
  exact row identity and decoded values as a mark click, even with hover off.
  As elsewhere, `interactive="static"` disables click input.
- Text is centered, supports newlines, inherits `--sn-font`, and optionally
  overrides its pixel size with `font_size`. Labels anchored inside a pane are
  nudged inward near its edges so live-edge text remains readable rather than
  half clipped. Browser-shaped coverage is cached
  per distinct live string/font and drawn as GPU quads. It shares the visible
  shader with picking and PNG export; no per-label DOM or extra storage binding.
  Coordinate-only ticks and navigation do not repack text. Membership, text or
  font changes rebuild the layer's bounded packed label storage, reusing
  unchanged rasterizations. Actual GPU storage limits raise `VRAM_BUDGET`;
  there is no public label-count cap. Rich placement/rotation and arrows remain
  later work.
- Literal and table-driven annotations merge into the same `marks`/`keys` tables:
  no annotation, kind, trace, or pane adds a client subscription. There are no
  Python row listeners or drawing-tool/state-table features in this PR.

### Styling

```python
from deephaven import empty_table
import deephaven.plot.sonar as sn

data = empty_table(80).update(
    [
        "X=(double)(ii / 2)",
        "Sym=ii % 2 == 0 ? `A` : `B`",
        "Y=(Sym == `A` ? 2.0 : 5.0) + sin(X / 10.0)",
        "High=Y + 0.1 + 0.4 * abs(sin(X / 5.0))",
        "Low=Y - 0.1",
    ]
)
styled = sn.scatter(
    data,
    "X",
    "Y",
    by="Sym",
    color="Y",
    color_scale="plasma",
    size="High - Low",
    size_range=[3, 10],
    opacity=0.8,
    symbol_map={"A": "diamond", "B": "square"},
    class_names={"axes": "my-axes", "colorbar": "my-colorbar"},
)
highlighted = styled.update_groups("Sym == `A`", color="red", line_width=3)
literal = styled.update_layers(color="rgba(0, 100, 255, 0.8)")
```

- Every shortcut exposes explicit registry-generated styling kwargs. `color`,
  `size` (point radius in CSS pixels), and `opacity` accept source columns,
  engine formulas, or literals. Numeric color uses a continuous ramp; numeric
  size/opacity use live linear domains. `size_range`/`opacity_range` set output
  endpoints; `*_map="identity"` uses values directly. Nulls fall through to
  group/layer defaults. Numeric scale names other than `linear` are rejected.
- Color scales: `viridis` (default), `plasma`, `rdbu`, or a list of CSS color
  stops. `color_range=[low_color, high_color]` overrides ramp endpoints.
  `color_scale="eq_hist"` builds a duplicate-aware empirical CDF in the engine;
  its colorbar shows percentiles, not original numeric values. Optional numeric
  colorbars use the same ramp as the shader and Deephaven number formatting.
- Categorical color uses the palette by default. `color_map="identity"` treats
  column/formula values as CSS colors; for example,
  ``color="Sym == `A` ? `red` : null"``. Dict `*_map` values map channel values
  to styles, or group values when no channel is supplied. Multi-column group
  keys use JSON arrays of their displayed values.
- `symbol`, `line_width`, and `line_dash` are group-only. Source columns or
  formulas must be constant within each `by` group; disagreement fails
  explicitly. Widths are literal CSS pixels, not continuous scales.
  Symbols: `circle`, `square`, `diamond`, `triangle`, `cross`, `x`, or an SVG
  path beginning with `M`/`m`. SVG paths are lazy 64-pixel alpha masks, not
  resolution-independent vector meshes. Dashes: `solid`, `dash`, `dot`,
  `dashdot`; phase restarts at each source segment.
- `*_sequence` and automatic group styles follow underlying group order by default;
  `*_default` provides fallback values. `style_persistent=True` selects
  first-seen lifetime assignments for every style channel.
  Styling payloads use float32; high-offset narrow style ranges do not have the
  compensated precision of coordinate channels.
- Histograms retain style values only when constant within an output bin;
  heatmaps apply their requested color aggregation and require other styles
  to be constant per cell. Ambiguous aggregate styles fail rather than picking
  arbitrary observations. Raw styling columns are preserved when positional
  transforms rewrite coordinates.

A live Table map contains the original typed `by` columns and one style column
named exactly `color`, `size`, `opacity`, `symbol`, `line_width`, or `line_dash`:

```python
from deephaven import empty_table, input_table, dtypes
import deephaven.plot.sonar as sn

data = empty_table(200).update(
    [
        "X=(double)(ii / 2)",
        "Sym=ii % 2 == 0 ? `A` : `B`",
        "Y=(Sym == `A` ? 2.0 : 5.0) + sin(X / 10.0)",
    ]
)
colors = input_table({"Sym": dtypes.string, "color": dtypes.string}, key_cols="Sym")
mapped = sn.line(data, "X", "Y", by="Sym", color_map=colors)
colors.add(empty_table(1).update(["Sym=`A`", "color=`salmon`"]))
```

Engine joins update existing and future groups through the existing `keys`
subscription, without extra exported tables, Python callbacks, row-payload
repacking, or `FIGURE` messages. Null map values fall through. Non-null Table
map/group-rule overrides beat row channels. `update_groups` returns a new figure
with ordered engine predicates over original `by` columns; later rules win.
Installing a new immutable figure is not an in-place command to an already
displayed widget; subsequent source/map ticks need no spec replacement.

Styling is opt-in: plain figures allocate no style-row buffer or map joins;
group-only styles travel once in `keys`; row styles upload only dirty ranges.
Scale-domain changes update uniforms rather than rewriting all rows. CSS color
decoding is cached; SVG work is deferred until a custom symbol is requested.
`class_name` styles the chart root; `class_names` supports `axes`, `colorbar`,
`legend`, `tooltip`, `toolbar` and the refinement indicator's `loading` class.

### Group styling controls

`by` defines trace boundaries. `by_style` chooses which channels automatically
distinguish those traces: default `["color"]`, or for example
`["color", "symbol"]`. `by_style=[]` disables automatic differentiation; groups
still exist and explicit styles/maps/sequences still work. Automatic assignments
share consecutive slots across all style channels, keyed by complete typed group
identity. `style_persistent=True` retains those slots through filtering/reappearance.
They do not assign separate channels to individual `by` dimensions.
Finite palettes/sequences repeat after their entries are exhausted.

`style_map=table` manages multiple styles together, keyed by the original typed
`by` columns. It joins once into group metadata; duplicate keys and incompatible
column types fail explicitly. Include any nonempty subset of `color`, `size`,
`opacity`, `symbol`, `line_width`, and `line_dash`. Unspecified/null values fall
through, and deleting a mapping restores underlying styles.

```python
from deephaven import empty_table, input_table, dtypes
import deephaven.plot.sonar as sn

data = empty_table(90).update(
    [
        "X=(double)(ii / 3)",
        "Sym=ii % 3 == 0 ? `A` : ii % 3 == 1 ? `B` : `C`",
        "Y=2.0 + 3.0 * (ii % 3) + sin(X / 5.0)",
    ]
)
styles = input_table(
    {
        "Sym": dtypes.string,
        "color": dtypes.string,
        "size": dtypes.double,
        "opacity": dtypes.double,
    },
    key_cols="Sym",
)
grouped = sn.scatter(
    data,
    "X",
    "Y",
    by="Sym",
    by_style=["color", "symbol"],
    style_map=styles,
)
styles.add(
    empty_table(1).update(["Sym=`A`", "color=`tomato`", "size=5.0", "opacity=0.8"])
)
```

Edit the exposed input table to update several styles in one engine operation.
Invalid live style values (such as misspelled CSS colors) show an error without
closing subscriptions. Correct the value in the same input table to recover;
the chart retains its zoom. Invalid CSS theme values likewise recover after a
CSS correction. GPU/device and transport failures retain their terminal handling.
No figure resend, mark-data changes, per-row style buffer, or extra subscription
is needed. Ordered group rules beat Table outputs; Table outputs beat row/literal
styles; explicit encodings, group dict maps, literals, sequences and defaults beat
automatic assignments. Overlapping unified and per-channel **Table** maps are
rejected; non-overlapping Table maps and dict maps may coexist.
`update_layers(style_map=None)` returns a new figure without the unified map.

Opt-in automatic defaults: symbols `circle/square/diamond/triangle/cross/x`;
dash patterns `solid/dash/dot/dashdot`; widths `1.5/3/4.5` CSS pixels; radii
`3/5/7/9` CSS pixels; opacity `1/0.75/0.5`. Color uses the inherited palette.
Explicit `*_sequence` follows the same `style_persistent` assignment mode.
Only requested group-style outputs become `Style_*` fields in `keys`, padded
with nulls where other layers do not use them. Automatic styles need no fields.
Saved PR6 specs with the older full style schema remain supported.

## Hover and legend

Tooltips use the hovered row's resolved color and mark/symbol shape, even when
that layer is absent from the legend. Numeric colors sample the actual color
ramp; live group overrides take precedence. Legends retain gradients for
continuous encodings. Scatter/marker swatches preserve each group's actual
symbol, including custom SVG paths, in tooltips, the legend and PNG export.
Unified hover starts next to the pointer without requiring a zoom first.
Combine `hover="x_unified"` with `crosshair="all"` for exact sampled-point
markers and x/y tracking lines for every visible trace in the active pane.
Samples are not interpolated: differing trace timestamps keep their own x
positions. Axis labels show sampled values, with coincident labels deduplicated.
With LOD, these are delivered representatives rather than undisclosed raw rows.
`crosshair=True` retains pointer tracking; `False` disables the crosshair.
Use `hover_anchor="pointer" | "data" | "pane"` and
`hover_side="left" | "right" | "top" | "bottom"` to choose placement;
measured tooltip dimensions keep it within the chart. Tooltips may extend beyond
their source pane so short/narrow panes do not truncate ordinary hover details.
Long content wraps; lists exceeding 240px scroll. Defaults are pointer anchoring
for unified hover and data anchoring otherwise.

### Linked figures

Figures on the same page that share a `link` name zoom/pan together and mirror
each other's hover:

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

trades = time_table("PT0.1s").update(
    [
        "Ts=Timestamp",
        "Sym=ii % 2 == 0 ? `AAPL` : `MSFT`",
        "Px=100 + sin(ii / 10.0) + (ii % 2) * 5",
        "Size=(int)(ii % 50) + 1",
    ]
)

prices = sn.line(trades, x="Ts", y="Px", by="Sym", link="desk")
volume = sn.bar(trades, x="Ts", y="Size", by="Sym", link="desk")
```

`link="desk"` syncs the `x` axis range, a mirrored crosshair and the hovered
`by` group's highlight. Use `link=sn.link("desk", axes=["x", "y"], hover=False)`
to pick axes (matched by name, including `y_right_1`) or disable hover sync.
Ranges are exchanged as wall-clock values, so calendar and non-calendar time
axes stay aligned. The figure you last navigated leads; following a live edge
there drives linked figures (they show as paused). Linking is browser-only and
adds no tables or server traffic. Selection/visibility sync are not implemented
yet and raise `UNSUPPORTED_OPTION`.

### Filtering

`filter_by` names source columns that dashboard input filters and linker links
may filter. With `required_filter_by`, the figure shows nothing (and the engine
computes nothing) until every required column has a value. `True` selects the
`by` columns.

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

trades = time_table("PT0.1s").update(
    [
        "Sym=ii % 3 == 0 ? `AAPL` : ii % 3 == 1 ? `MSFT` : `GOOG`",
        "Px=100 + sin(ii / 10.0) + (ii % 3) * 5",
    ]
)

by_symbol = sn.line(trades, x="Timestamp", y="Px", by="Sym", required_filter_by="Sym")
symbols = trades.select_distinct("Sym")
```

In a dashboard, add an input filter on `Sym`, or use the Linker to link the
`symbols` table's `Sym` column to the figure. While the linker is picking, the
figure shows a button per filterable column to end the link on. Double-click a
row in the source table to send its value. Linked values
override input filters on the same column; removing the link falls back to the
input filter. A value that does not parse for the column type shows the error
over the chart. While no rows match, axes without a configured `range` draw no
ticks rather than a placeholder domain.

Each filter change rebuilds that client's `marks` and `keys` tables on the
server; the client swaps both only after their snapshots arrive, so it keeps
showing the previous data meanwhile. Other clients and the shared unfiltered
figure are unaffected. With LOD, the level layout comes from the unfiltered
source so the chart contract is stable. Unlike Deephaven Plotly Express,
filter columns are not automatically added as `by` partitions.

### View control

`sn.view(figure)` drives a figure's view from Python. Display the view instead
of the figure; each method applies to every client currently showing it and is
replayed to clients that open it later. Each client then keeps its own view
as its user interacts.

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

ticks = time_table("PT0.1s").update(
    [
        "Sym=ii % 2 == 0 ? `AAPL` : `MSFT`",
        "Px=100 + sin(ii / 10.0) + (ii % 2) * 5",
    ]
)

changes = []
prices = sn.view(
    sn.line(ticks, x="Timestamp", y="Px", by="Sym", filter_by="Sym"),
    on_change=changes.append,
)
```

Then, for example: `prices.set_range("y", (98, 104))`, `prices.set_range("y",
None)` (autorange), `prices.pause()`, `prices.follow(window="5m")`,
`prices.set_hidden(["MSFT"])`, `prices.search("AA")`, `prices.reset()`, and
`prices.set_filters({"Sym": "AAPL"})`. View filters override dashboard values
for the same columns. `on_change` receives
`{"client", "origin", "revision", "state"}` shortly after a client's view
settles, where `state` holds per-pane axis `ranges`, `following`, `hidden`
labels and `search`. `origin` is `"api"` for changes caused by the view's own
methods and `"user"` otherwise. No `deephaven.ui` is involved.

Window buttons preserve y by default. Opt into visible-delivered-endpoint fitting
with `x_axis=sn.axis(fit_y_on_window=True, range_buttons=[...])`.
Explicit fixed y ranges are preserved. This fits the currently delivered detail,
not undisclosed raw rows inside aggregate buckets.

```python
from deephaven import empty_table, time_table
import deephaven.plot.sonar as sn

groups = empty_table(3).update(
    ["Sym=ii == 0 ? `A` : ii == 1 ? `B` : `C`", "Band=3.0*ii"]
)
samples = time_table("PT0.2s").update("Step=ii").tail(100)
data = samples.join(groups).update(
    ["Value=Band + sin(Step / 10.0)", "Note=`Live sample`"]
)
interactive = sn.line(
    data,
    "Timestamp",
    "Value",
    by="Sym",
    hover="x_unified",
    hover_data=["Note"],
    hover_template="%{label}: %{x}\nValue: %{y}\n%{Note}",
    crosshair=True,
    legend="top",
    legend_stats=["last", "count"],
    last_value_labels=True,
    class_names={"legend": "my-legend", "tooltip": "my-tooltip"},
)
```

- `hover="closest"` (default) uses an on-demand GPU integer pick pass over the
  exact visible glyphs. It reuses mark buffers, transforms, masks and clipping,
  copies one ID pixel, and rejects stale data/pointer results. Line/area hits
  identify the source row at the start of the picked segment.
- `hover="x"` chooses the nearest-x mark in the nearest visible trace;
  `"x_unified"` lists one nearest-x mark for every visible trace. Sorted indices
  build asynchronously in bounded chunks on first use, with a loading message.
  X/membership changes refresh affected indices; y-only ticks need no rebuild.
  Pointer lookup uses binary searches, not scans of the source table.
  Tooltips anchor to data rather than chasing the pointer, and ordinary labels
  do not intercept mouse input. Unified lists anchor vertically near the plot
  top. Only overflowing lists accept pointer/keyboard scrolling; scrolling over
  them does not zoom the chart. Moving back onto the plot resumes hover.
- `hover_data=[...]` adds requested columns to existing typed mark slots and
  category dictionaries. String details remain dictionary encoded; there are
  still exactly two tables/subscriptions. `hover_text="Column"` is also a channel.
  Templates support `%{x}`, `%{y}`, `%{label}`, `%{group.Column}` and any requested
  hover column name. Templates are text, not HTML or executable expressions.
  Numeric/time labels use Deephaven's formatting and timezone settings.
- `crosshair=True` adds pointer lines and axis labels; `tooltip=False` hides
  tooltips without disabling hover. `hover=False` disables hover queries.
  `interactive="view"` disables hover/picking by default while retaining
  zoom/pan; `"static"` also disables navigation. An explicit hover mode overrides
  the preset. Selection is available only in full mode. The toolbar defaults on
  for full/view and off for static; the context menu defaults on only for full.
  `toolbar=False` and `context_menu=False` independently disable those surfaces.
- Legend click toggles a trace, double-click isolates it (again restores all),
  and legend hover highlights it. `legend_highlight=False` disables only legend
  highlighting; `legend_dim_opacity=0.3` (default, range 0–1) sets the multiplier
  applied to other traces' existing opacity. Neither setting changes plot hover.
  Visibility uses stable layer/group IDs and survives ticks/reappearance.
  Search appears above ten traces by default. Set `legend_search=True` to show it
  for any trace count, or `legend_search=False` to disable it. Disabling search
  clears the filter and restores all legend entries. In top/bottom mode, search
  occupies a compact pinned slot beside the scrolling traces; disabling it
  reclaims that space. The horizontal row and scrollbar space stay reserved,
  including when search has no matches, so scrolling/filtering does not resize
  the plot. Above fifty matching traces, measured cells
  virtualize the list. `legend=False` disables legend chrome; `left/right` use
  vertical lists and `top/bottom` use horizontal, scrollable lists outside the
  plot. `inside/per_pane` overlay it (currently one pane).
  Docked legend and colorbar dimensions and last-value label widths are measured
  after CSS/font changes and reserve separate lanes so labels do not run into
  the legend.
  Legend width is measured from all underlying names/statistics, independent of
  search and virtual scrolling. Vertical legends use the available chart height.
  Left/right legends show statistic captions once in a pinned header above the
  scrolling rows, with aligned values underneath. Top/bottom legends keep their
  per-item captions.
- `legend_stats=["last", "min", "max", "avg", "sum", "count"]` requests only
  those engine aggregations on the y/value channel per group. Sparse `Stat_*`
  display columns travel in `keys`; no client row scans or extra subscriptions.
  `last` means source-table order, not maximum x. `last_value_labels=True`
  displays each group's last row beside the y axis and requests `last`.
  This does not add `last` to the legend: only statistics explicitly listed in
  `legend_stats` appear there.
- Optional `on_click`, `on_annotation_click`, `on_hover`, `on_unhover`, `on_legend_click` and
  `on_legend_double_click` callbacks execute in the creator's execution context.
  Hover changes are throttled to 16 ms; unhover receives `None`. Mark payloads
  include `pane`, `layer`, exact `row` identity, `group`, `values`, `x`, and `y`
  (normalized plot coordinates). Group display values are strings/null; int64
  channel values are exact decimal strings. Legend callbacks receive `layer`
  and `group`; returning literal `False` cancels the default action. Only an
  installed callback sends messages; only legend cancellation requires an
  acknowledgement. Callback/transport errors are surfaced, not ignored.

### Navigation, selection and export

- Wheel zooms around the pointer; Shift/Alt constrain it to x/y. Drag the plot
  to pan, or drag an axis to zoom that axis alone. Dragging near an axis end
  stretches it while anchoring the opposite end. Double-click or Reset restores
  automatic ranges.
- The icon toolbar occupies a reserved top-right lane outside the plot, with
  accessible labels and hover titles. It switches pan/box-zoom/box-select modes,
  places clear-selection beside box-select, resets ranges, downloads PNG and
  enters/exits fullscreen. Shift-drag selects in
  full mode without changing the active mode. Escape cancels a drag and clears
  selection. Selection tests row anchor positions inside the box, not complete
  glyph/segment intersections. Other rows retain their styles with alpha
  multiplied by 0.3. Selected semantic row identities survive modifications and
  shifts; removed rows and recycled slots cannot inherit selection.
- Right-click offers reset/PNG and, when a mark is hit at that exact position,
  copy values/group or hide group. Clipboard/fullscreen permission failures
  remain visible and dismissible without disabling the chart.
- PNG captures the current-resolution marks, grid/axes and visible legend
  labels/statistics/swatches/colorbars at device-pixel resolution, respecting
  complete trace names wrapped into expanded export rows, gradient/mark-shaped
  swatches, clipping and hidden-group opacity. Plot dimensions are preserved.
  Toolbars,
  tooltips and scrollbars are omitted. It is not a screenshot of arbitrary
  host CSS: shadows, complex custom backgrounds and offscreen legend rows
  are not reproduced.
- Saved dashboard **panel layouts** retain manual axis ranges (including exact
  int64 origins), selected streaming windows, follow/pause state, hidden groups
  and drag mode. Automatic axes remain automatic;
  selection/data rows are not serialized. Multi-pane axis identities include
  both pane and local axis name. Saving/loading uses the host's
  `panelState` contract, not local storage or a new table. This does not make
  unsaved IDE panels survive a browser refresh. Embedded component consumers
  can supply `savedView`/`saveView`; they own their persistence boundary.
- `on_double_click` receives normalized `x/y`; `on_select` receives
  `{pane, ranges, layers: [{layer, groups, count}]}` with exact int64 ranges
  as decimal strings. `on_deselect` receives `{pane}`. `on_relayout` fires
  250 ms after navigation settles with `{pane, axes, follow, following}`.
  `following` maps each pane-local axis name to its active-follow boolean;
  `follow` is true if any axis in that pane is actively following. Mode
  and legend changes persist without producing false relayout events.
  Events use the existing bounded widget messages; oversized selection
  summaries fail explicitly rather than silently truncating.
- `max_fps=10` caps scheduled redraws without changing subscriptions or
  dropping table deltas. `render_on="interval:250ms"` coalesces data-driven
  redraws; `"tick"` is the default. Interactions remain responsive and can
  flush the latest accumulated data early. Hidden/unchanged charts do not
  continuously animate. The host
  "open as table" accessibility fallback remains PR36 work.

The default legend is borderless and theme-native, with rounded swatches,
soft hover backgrounds, and muted statistic captions above aligned numeric
values. Keyboard focus remains clearly visible.
Legend styling uses ordinary CSS through `class_names["legend"]`. For example:

```css
.my-legend {
  --sn-legend-font: 14px sans-serif;
  --sn-legend-background: #fff;
  --sn-legend-border: #ddd;
  --sn-legend-row-height: 36px;
  --sn-legend-item-width: 300px;
}
```

`--sn-legend-item-width` sizes cells in virtualized horizontal legends; smaller
legends fit each item's label/statistics naturally. Vertical statistics remain
readable via scrolling when the legend reaches its responsive width limit.
The default minimum row height is 40px (growing with larger fonts) and border
color is transparent. Ungrouped layers use their y-channel name rather than
an opaque layer number when no label is supplied.
Docked labels fit their content up to 160px, then wrap to two measured lines;
only text beyond the second line is ellipsized. Hovering the row shows
the full name. `--sn-legend-label-width` changes that limit.
`--sn-legend-muted` and `--sn-legend-hover-background` override the default
theme-derived caption and hover colors.

### Long legend names

```python
from deephaven import empty_table, new_table
from deephaven.column import string_col, double_col
import deephaven.plot.sonar as sn

strategies = new_table(
    [
        string_col(
            "Strategy",
            [
                "Short",
                "North America investment-grade credit — long-term portfolio",
                "Global macro systematic strategy with a very long descriptive name",
            ],
        ),
        double_col("Band", [0.0, 3.0, 6.0]),
    ]
)
points = empty_table(100).update(["X=(double)ii / 10"])
long_names = sn.line(
    points.join(strategies).update("Value=Band + sin(X)"),
    "X",
    "Value",
    by="Strategy",
    legend="right",
    legend_stats=["sum"],
    last_value_labels=True,
)
```

All automatic group styles and explicit `*_sequence` use consecutive slots for
underlying groups. Removing a group from the data shifts subsequent styles;
legend search, hiding and isolation never change assignments.
`style_persistent=True` retains first-seen assignments for
the chart's lifetime instead (default `False`). This applies to color, symbol,
dash, width, size and opacity. Colors use the Deephaven theme palette and repeat
only after it runs out. Explicit literals/maps/rules/defaults retain precedence
and live table/row styles still update: persistence preserves assignments, not
frozen style values. Continuous domains and theme changes still apply.

The built-in 1M-row, two-trace test measures complete indexed hit lookup
(including payload decoding) below 1 ms p95 after activation. GPU readback and
DOM tooltip rendering are separate costs, not covered by that CPU threshold.

## Downsampling and levels

Continuous line/area layers default to `downsample="m4"`; continuous bars default
to `"sum"`. Small views remain raw. `max_raw_rows` defaults to 100,000 **per layer**;
lower it to reduce native subscription/snapshot work when prioritizing interaction
latency. `downsample=False` disables generated levels and their raw-budget guard
for that layer.

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

ticks = (
    time_table("PT0.01S")
    .update(
        [
            "Sequence=ii",
            "Trace=(int)(Sequence % 4)",
            "Value=100 + sin(Sequence * 0.02)",
            "Volume=Sequence % 100",
        ]
    )
    .tail(200_000)
)

price = sn.line(ticks, "Timestamp", "Value", by="Trace", max_raw_rows=5_000)
volume = sn.bar(ticks, "Timestamp", "Volume", by="Trace", max_raw_rows=5_000)
lod_example = price / volume
```

### Seeded ticking demo

Run [examples/downsampling.py](./examples/downsampling.py) in the Deephaven Python
console and open `downsampling_demo`. Unlike the small example above, this starts
with **one million retained source rows**: four 250 Hz traces with single-sample
positive/negative spikes, appending and removing 1,000 total rows/s in 100 ms
clock batches. Delivery also depends on the server's update-graph cycle.
Timestamps are simulated. The lower pane shows summed volume
for trace 0, sharing the time axis. Each layer has a 5,000-row raw budget.

Try these in order:

1. **All:** view the full rolling history (about 16 minutes 40 seconds). M4
   keeps spikes that averaging or every-Nth sampling can lose; volume is summed
   into buckets rather than represented by an arbitrary sample.
2. **1m**, then **10s:** inspect progressively finer buckets, including
   sub-second widths. Hover a mark to
   see its `lod`, `bucket_count`, extrema and endpoints with the default tooltip.
3. **1s:** the line window contains about 1,000 original rows across all four
   traces, allowing raw refinement within budget, including overfetch and edge
   neighbors. The volume pane can refine sooner because it has only one trace.
   Raw tooltips no longer contain aggregate bucket fields.
4. Pan or zoom into an older spike to pause following; incoming data continues.
   Resume or choose a range button to return to the live edge. **All** restores
   the full retained history, not expired rows.
5. Toggle traces in the legend and export a PNG at coarse and fine zooms.

The source tables stay full resolution; the connection delivers selected levels.
Navigation reprojects existing geometry immediately, then refines after quiet
input. Engine setup and native snapshot decoding still have costs; this is not
a guarantee of uninterrupted 60 fps. Increase `HISTORY_ROWS` cautiously;
source memory/setup and aggregate rows per group are not bounded by the raw
budget. Use a multiple of 100 to keep the retained clock batches aligned.

Verified with the installed widget: about 3,050 coarse marks across both panes,
refining to about 2,500 raw marks after selecting **1s**. With a 100 ms engine
cycle, both the million-row demo and a 1,000-row variant had no long tasks,
no snapshot installations or renderer uploads during sustained wheel input,
and maximum animation-frame gaps of about 9.4 ms on M1 Max/Metal. The previous
million-row path delivered about 31,600 marks and stalled for over a second.
Counts and timings depend on viewport, hardware and source cadence; this
focused check is not full benchmark certification.

### Reduction behavior

- M4 retains original first, last, minimum and maximum source records per
  `(layer, group, x bucket)`, deduplicating repeated representatives. Their row
  styling and exact integer/time coordinates survive. One nonfinite-y record per
  bucket represents gaps; multiple gaps inside one bucket are not reproduced
  exactly. Zoom to raw data for their full topology.
- Sum aggregates bar heights (`y - y2`) with a zero baseline. Other row channels
  use the first representative. Integer sums stay integer and follow Core's
  long arithmetic semantics. Bucket IDs include the group, remain stable when
  their representative changes, and have an engine-side collision check.
- Numeric widths grow by factors of four. Absolute-time widths include 1, 5,
  15, 100 and 500 nanoseconds, microseconds and milliseconds, then 1s, 5s,
  15s, 1m, 5m, 15m, 1h, 4h, 1d and 1w, then grow by four; these are fixed
  durations, not month/session-aligned intervals. Calendar-axis buckets use
  business nanoseconds. Exact widths are fixed for a connection and declared
  virtually through the coordinate type's range, so later growth can coarsen
  without rebuilding the figure.
- The client chooses the finest bucket width targeting two representatives per
  horizontal pixel **across all source groups in each layer**, accounting for
  four representatives per M4 bucket and one per sum bucket. Initial delivery
  targets roughly 1,000 representatives per layer. Gaps, overfetch and the
  minimum one bucket per group can exceed these density targets.
  The client chooses a filtered raw view when its estimated count fits.
  The engine checks the exact raw count, including line/area edge neighbors.
  Refreshing raw views also switch to an aggregate fallback inside the engine if
  their count grows beyond budget; they do not first deliver oversized raw data.
  Aggregate row counts still multiply by the number of groups.
- Only requested levels are built. Coarse levels cover the source; fine levels
  aggregate complete visible buckets. A small connection-owned LRU bounds
  retained derived levels. Global and bucket extrema use sharded engine
  aggregation rather than one enormous refreshing sorted multiset. Range
  refinement lazily retains one x-sorted engine view per eligible source.
  Quantized overfetch and a 250 ms quiet-input debounce avoid a request per
  wheel/pan frame. Held pointer gestures remain active until released.
  Old marks stay visible until the replacement's first snapshot arrives;
  viewport state is unchanged. During gestures, existing GPU geometry is
  reprojected without syncing incoming data; obsolete replies are discarded and
  pending replacement subscriptions are cancelled. Accumulated live changes
  sync after input settles. The canvas is slightly blurred during navigation
  and refinement; axes remain sharp.
  Startup waits for viewport-sized detail instead of showing the conservative
  initial downsample. A small corner spinner indicates initial loading and
  requests lasting over 150 ms, including queued navigation; subsequent updates
  preserve the previous geometry. Same-resolution coverage refreshes use the
  same spinner, not a misleading refinement label. Style
  it with `class_names={"loading": "my-loading-status"}`. Group colors and
  automatic style sequences use source-group order, not LOD row ordering or
  viewport membership, so refinement does not reshuffle them.
- LOD-enabled figures request 100 ms native subscription intervals by default;
  other figures retain the 1 s default. The engine's own update cycle still
  limits source cadence. A one-second engine cycle can replace an entire
  one-second rolling history in one delivery; the 1,000-row check still had a
  roughly 50 ms native stall with that cycle. Use a 100 ms engine cycle for
  the demo's intended cadence (`-DPeriodicUpdateGraph.targetCycleDurationMillis=100`
  when launching an embedded server).
- Live global source summaries size automatic axes and request following coverage,
  including positive-only bounds for log axes. Following ticks stop at delivered
  geometry, rather than exposing a gap when source metadata arrives first.
  Bar y bounds use delivered sums.
  Following windows move inside the engine, keeping latest data and live
  annotations in the same marks update without periodic coverage swaps.
  Hover/click on aggregate records adds `lod`, `bucket_start`, `bucket_end`,
  `bucket_count`, `bucket_min`, `bucket_max`, `bucket_first`, and `bucket_last`.
  Calendar bucket endpoints are reported in wall-clock time; the endpoints bound
  a business-time interval that may cross a closure.

Categorical layers and scatter, OHLC/candlestick, histogram and heatmap remain
raw. Their registry defaults for future density/OHLC/rebin reducers are preserved
as metadata, not implemented aggregation. Other unsupported reducer choices fail
explicitly. `levels=`/`timeframes=` do not configure generated widths yet.
LOD improves delivered row counts; it does not eliminate engine aggregation,
native JS API decoding or snapshot-swap costs. Use the actual installed-widget
benchmark rather than treating small renderer tests as performance certification.
`max_raw_rows` is a per-layer raw-detail threshold, not a global memory cap.
Aggregate rows still scale with groups, gap representatives and overfetch;
even one bucket per group can be large. There is no arbitrary trace-count
rendering blocker. Unsupported reducers, request timeouts and GPU/resource
failures report errors rather than silently producing an empty chart.
Timezone formatting follows the Deephaven host timezone setting.

## Transport v1

The [JSON Schema](src/deephaven/plot/sonar/schema/sonar-spec.v1.json) and
[TypeScript interfaces](src/deephaven/plot/sonar/schema/sonar-spec.v1.ts) are
generated from frozen Python spec dataclasses. Unknown structural fields and
unsupported versions are rejected; extensible `options` dictionaries carry
feature metadata.

Exactly two tables cross the export boundary, regardless of composition size.
Internal per-layer engine tables are merged; no Python per-tick listener,
per-layer client subscription, or per-row Python callback is used.

| Table   | Columns                                                                                                                                                                                                                                      |
| ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `marks` | `Layer` int, `GroupId` long, `Lod` int, `RowIdHi`/`RowIdLo` int; typed channel slots                                                                                                                                                         |
| `keys`  | `Kind` int (0 group, 1 category, 2 calendar session, 3 source summary), `Layer` int, `Axis` string, `Id` long, `Key` string, `Label` string, `Order` long; `B0…` nullable strings; optional `Style_*` overrides and `Stat_*` display columns |

- Slots: `F0…` double, `I0Hi`/`I0Lo` int pairs, `C0…` long category ids.
  Slots are reused across layers: width is the maximum per-type channel count
  in a layer, not the sum. Either coordinate may carry any scalar type.
- `B0…` hold display values for the `by` columns named/typed in each layer's
  spec. This avoids reserved-name and heterogeneous-type conflicts between
  layers; `Key` preserves the typed value tuple, including nulls.
- Calendar positional channels carry business nanoseconds; their `wall:<channel>`
  companions retain raw timestamp words. Kind-2 rows identify `(Layer, Axis)`
  sessions; `Label` is JSON `[wallStart, wallEndExclusive, businessStart]` with
  exact decimal strings. `Key` is `calendar:<registered name>:<wallStart>`;
  `Order` is the wall start. They do not consume trace palette/category slots.
- Tuple encoding: concatenate each Java type name plus `:`, then `N;` for null,
  or `V<UTF-16-length>:<String.valueOf(value)>;`. Empty tuple is `""`.
  Hash is Guava `murmur3_128().hashUnencodedChars(encoded).asLong()`.
  An engine-side distinct-tuple collision guard fails explicitly with
  `GROUP_HASH_COLLISION`; repeated occurrences of one tuple are not collisions.
  Group ids are shared across layers for identical typed value tuples.
- Base logical identity is `(Layer, RowIdHi, RowIdLo)`; transport/arena identity
  also includes `Lod`, so the same logical row can appear at multiple levels.
  Default ids are engine-assigned
  monotonic longs, stored by `update` without column/position dependencies.
  They move with shifted rows and survive modifications. Removal/reinsertion
  creates a new identity, including sort operations that express a move as
  removal/addition. `row_id="ExistingLong"` supplies producer-owned identity
  when it must survive sorting, filtering, or source reconstruction.
- Layer ids are local to a figure, stable under updates. Composition remaps
  colliding ids when importing another figure; existing operands are unchanged.
- Long and temporal channels remain exact split integers; Instant/ZonedDateTime
  use epoch nanoseconds, LocalDate epoch days, LocalTime nanoseconds
  since midnight. Null longs use the engine's `NULL_LONG` split representation.
  In a raw split word, a JS API null denotes the bit pattern `0x80000000`;
  decoders must restore that bit pattern before recombination.
  Numeric nulls become NaN. Category null is a dictionary value, not `"null"`.
- `figure.spec`/`figure.tables` remain the raw, source-backed roundtrip contract;
  supplied LOD rows still roundtrip there. A client connection derives its own
  bounded view from level zero, augments eligible layers with typed `lod:*`
  channels and `options.lod = {algorithm, widths, max_raw_rows}`, and declares
  generated level IDs. The source figure is not mutated.
- Kind-3 rows use `Key="lod:<layer>"`, empty `Axis`, and JSON `Label` containing
  `count` plus exact string `[min,max]` pairs (or null) for positional channels
  and `positive_<channel>` bounds for log axes. They occupy no palette/category slots.
- The widget stream pushes one initial `FIGURE` message containing `spec` and
  `tables: {"marks": 0, "keys": 1}`, with exactly two native table references.
  No retrieval command or per-layer round trip is needed. The wheel registers
  the JS plugin with the host.

## JavaScript model

The [JS source](src/js/src/) separates transport, storage, and the widget UI:

- `transport/DeltaSource.ts`: column-major snapshots and deltas. Removals use
  pre-shift physical keys; simultaneous surviving-row shifts precede additions
  and modifications, which use post-shift keys.
- `transport/jsapi/`: one borrowed-table subscription per source. Only changed
  cells are copied into typed arrays. Long hashes remain `BigInt64Array`;
  split integer/time words remain `Int32Array`. Unsafe physical keys
  (magnitude at least 2^53) fail explicitly.
- `model/MarkArena.ts`: semantic identity to stable slot, geometric buffer
  growth, recycled tombstones, source-ordered group membership, and exact dirty
  column/active ranges. Snapshot replacement diffs values as well as identities:
  unchanged cells produce no channel writes.
- `model/KeyIndex.ts`: constant-time active group/category lookup, cross-layer
  group palettes, persistent category slots, and encoded-key collision checks.
- `model/SonarModel.ts`: owns fetched tables, sources, and the widget. Readiness
  waits for both initial snapshots. Disposal closes only client-owned resources.
- `SonarView.tsx`: loading, explicit errors, and chart ownership after both snapshots.

Steady state uses one widget stream and two table subscriptions regardless of
layer, group, or level count. `replaceMarks` allows one pending filtered source;
the old marks subscription stays live until its replacement snapshot arrives,
then closes. A swap can therefore briefly have three subscriptions total.
The caller still owns a replacement source's borrowed table.

**JS API performance limitation:** its public subscription events omit native
row-shift ranges. The MVP adapter scans the complete row-key index on every
update and matches surviving rows in order to recover those shifts. This is
O(total subscribed rows), even for a small delta; it does not read unchanged
cells or resend table data. Native shift-aware transport can supply the same
normalized delta contract without that scan. Do not treat the arena benchmark
as evidence of end-to-end ingestion performance.

Disconnects are terminal with an explicit reopen instruction; automatic
reconnection is not implemented. Interaction `EVENT` messages are accepted;
legend callbacks use bounded `EVENT_RESULT` acknowledgements with no references.
Live spec patches are explicitly rejected. Navigation sends one compound
`LOD_VIEW` message: `{type, request, layers: [{layer, level, range?, follow?}]}`.
Ranges contain two exact scalar strings in internal coordinates (business time
on calendar axes). With `follow: true`, their difference defines a trailing
coverage span anchored to the live engine maximum, not fixed coordinates.
The same raw-row budget guard applies; source filtering/aggregation still costs
engine work. `LOD_MARKS` echoes the request and carries one replacement
marks reference; validation failures return `LOD_ERROR` with a message and no
references. These control messages do not reconstruct the figure or add a
subscription per group/level.

## Renderer and browser boundary

- [render/](src/js/src/render/) is DOM-free. `SonarRenderer` resolves groups,
  cached block extrema, category ordering, named axes, and view transforms.
  `WebGpuBackend` owns persistent column/index/uniform buffers. Ticks upload
  changed coordinate ranges; rolling windows append to reusable circular group
  geometry instead of rebuilding every trace's index buffer. Reorders fall back
  to a correct rewrite; value-only changes retain geometry.
  Zoom/pan change uniforms, not coordinate payloads.
- One `GPUDevice` and compiled pipeline are shared across figures. Closing a
  chart releases its buffers, not that device. Device loss gets one recovery;
  subsequent loss, validation errors, missing WebGPU, and resource limits
  produce explicit errors. Terminal widget errors close its transport resources.
- [chart/](src/js/src/chart/) owns DOM axes, user formatting, CSS, resize,
  pointer input, and coalesced frame scheduling; idle charts have no frame loop.
  Background and gridlines sit behind the transparent WebGPU mark canvas;
  axis borders and labels remain above it.
  At most one frame is in flight; newer input replaces pending work instead of
  building a queue of stale zoom frames.
  Wheel zooms around the cursor (Shift: x only, Alt: y only); drag pans;
  double-click restores autorange. Manual domains survive ticking updates.
- Linear, log, temporal, and categorical axes are supported. Nanosecond/int64
  coordinates retain raw words until shader-side origin subtraction. Temporal
  labels use Deephaven formatters and the user's timezone; LocalDate/LocalTime
  remain wall-clock values. Doubles use compensated float32 pairs, not native
  GPU float64: extremely narrow high-offset ranges can still lose precision.
  Coordinates outside normal float32 magnitude and unrepresentable domains
  fail with `NUMERIC_RANGE_UNSUPPORTED`; dynamic normalization is not implemented.
- Only raw level zero is drawn. Unsupported marks/layouts fail explicitly
  instead of showing an incomplete successful figure. Broader layout remains
  represented in the spec; the renderer does not impose a grammar restriction.

CSS custom properties may be inherited from any chart ancestor:

```css
.my-dashboard {
  --sn-background: #15171c;
  --sn-foreground: #e8eaf0;
  --sn-grid-color: #343840;
  --sn-color-0: #ff6666;
  --sn-line-width: 2;
  --sn-point-radius: 3;
  --sn-font: 12px sans-serif;
}
```

`--sn-color-N` overrides entry N of the inherited `--dh-color-chart-colorway`
palette (all host entries are retained). Without a host colorway, Sonar uses
its ten-color fallback palette. Fonts inherit `--font-family-sans-serif`;
`--sn-font` overrides the complete font shorthand. Ancestor class/style and stylesheet changes schedule
the next frame; generated chart chrome does not trigger a render-feedback loop.

## End-to-end benchmarks

Rebuild/install the plugin first (omit `--js` only when intentionally reusing
existing JavaScript assets), then run from the activated repository environment:

```sh
python tools/plugin_builder.py --js --reinstall sonar
npm run benchmark --workspace=@deephaven/js-plugin-sonar -- \
  --scenario line_by --rows 1000000 --groups 40 --rate 10000 --headed
npm run benchmark --workspace=@deephaven/js-plugin-sonar -- \
  --scenario scatter_1m --headed
node --test plugins/sonar/benchmark/compare.test.mjs
```

The driver starts and stops its own loopback server (port 10025), opens the
**installed widget**, and repeatedly zooms while real engine updates continue.
`line_by` and `churn` retain the latest requested rows; `append_only` grows;
`scatter_1m` defaults to a static million-row scatter. Rates must be divisible
by ten. The benchmark engine explicitly uses 100 ms update cycles; it does not
reconfigure another server.
`ohlc_stream`, `heatmap_tick`, `histogram_tick`, and `bar_tick` exercise the
additional marks. `styling_tick` exercises ticking numeric color, size, opacity
and colorbar chrome; `group_style_tick` exercises a unified multi-style ticking
Table map and automatic group symbols through the installed plugin.
`layout_tick` builds four panes and five ticking line/scatter/area layers on one
canvas, with weighted nested stacks, an overlay and shared x ranges.
`annotation_tick` exercises a rolling mixed-kind annotation table (markers,
labels, reference lines, rectangles and bands), plus the literal `sn.hline(100)`.
`streaming_tick` uses exact timestamps, a following half-second window,
range buttons and expanding y bounds. It alternates 500 ms following periods
with 500 ms concurrent wheel input, resumes through the actual toolbar, and
reports following/paused frame samples and resume counts. It does not force
continuous redraws while only data ticks are arriving.
For a bounded annotation smoke:

```sh
npm run benchmark --workspace=@deephaven/js-plugin-sonar -- \
  --scenario annotation_tick --rows 10000 --groups 20 --rate 1000 --seconds 3 --headed
```

For the same bounded streaming smoke, use `--scenario streaming_tick`.
`calendar_tick` registers the test core calendar and generates trading-minute
events across lunch breaks, weekends and DST, using exact engine-projected
coordinates and session shading. It alternates follow and wheel-pause phases
like `streaming_tick`; the calendar is a test schedule, not an exchange calendar.

`zoom_lod` keeps the full ticking source on the server and zooms through
generated M4 levels toward raw delivery, then outward. Results include observed
`interaction.lod_levels`, `interaction.max_resident_rows`,
`interaction.raw_refined`, `interaction.raw_max_resident_rows`,
per-observed-level completed-frame metrics in `interaction.lod_by_level`, and
`metrics.lod.{resident_rows,source_rows,levels}`. Verify level zero was actually
observed; a short run or slow server may not complete refinement.

```sh
npm run benchmark --workspace=@deephaven/js-plugin-sonar -- \
  --scenario zoom_lod --rows 50000000 --groups 1 --rate 1000 \
  --heap 24g --max-raw-rows 5000 --seconds 45 --interval 100 --headed \
  --startup-timeout 180 --assert-targets
```

`--heap` sets only the owned benchmark server's maximum Java heap (default 2g);
check available shared-machine memory before a large run. `--max-raw-rows`
records the per-layer raw budget in the workload. Historical raw line/scatter
scenarios explicitly disable downsampling for comparable measurements.

On Apple M1 Max/Metal, Chromium 147 and Core 42.7, a 45-second run with this
50M-row rolling source and configured 1,000 source rows/s observed levels
`[0, 3, 9, 10]`, including actual raw refinement. Completed-frame throughput was
80.4 fps overall and 79.4-81.3 fps at each observed level. Resident marks peaked
at 4,100 rows; raw marks peaked at four, below the 5,000-row budget. There were
no errors. Source rate is not delivered mark ingestion: most new rows fall
outside the deeply zoomed view.

The model-to-first-completed-frame time was 187 ms, but figure assignment to
observed completion was **30.5 s**, including server-side setup. Two main-thread
long tasks (longest 118 ms) and a 108 ms maximum animation-frame gap mean the
strict uninterrupted-60-fps target **still fails**. These measurements establish
bounded refinement and per-level throughput, not stall-free transitions, fast
end-to-end startup, or coverage of every virtual level.

`hover_legend` combines ticking group statistics, last labels, extra hover data,
unified hover and concurrent zoom/pointer movement. For example:

```sh
npm run benchmark --workspace=@deephaven/js-plugin-sonar -- \
  --scenario hover_legend --rows 1000000 --groups 40 --rate 10000 --headed
```

For aggregated scenarios, the requested source row rate is
not the measured number of resulting marks applied by the client.

- `--headed` enables native GPU testing where headless Chromium exposes only
  SwiftShader. Hardware runs reject software adapters. `--software` explicitly
  opts into software rendering; these results cannot certify hardware targets.
- `--seconds`, `--port`, `--output`, and `--startup-timeout` control duration,
  ownership, JSON location, and bounded startup waiting (default 180 seconds).
  Relative output paths are relative to the command's working directory.
- `--cpu-profile /absolute/startup.cpuprofile` captures Chromium CPU samples from
  figure assignment through the first completed data frame. Open the file in
  Chrome DevTools to inspect native JS API storage/decoding and Sonar work.
- `--interval` experiments with native subscription batching, default 1000 ms.
  This preserves the JS API's existing cadence. Shorter is **not automatically
  faster**: every update still scans the complete physical-key index.
- Results default to [benchmark/results/](benchmark/results/), with workload,
  CPU/browser/adapter/server metadata, stage percentiles, errors, and two
  distinct startup measurements. The JSON format is version 2. Implementation
  metadata records the installed Python plugin version and local built JS bundle
  SHA-256; rebuild/reinstall before measuring so that bundle matches the server.

| JSON field                                      | Meaning                                                                                                                            |
| ----------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `metrics.fps`                                   | GPU-completed frames per second, not rAF cadence                                                                                   |
| `metrics.stages.cpu_frame`                      | CPU draw preparation, including sync/upload when required                                                                          |
| `metrics.gpu_ms_per_frame`                      | Optional timestamp-query render-pass duration; otherwise null                                                                      |
| `metrics.ingest_rows_per_s`                     | Applied added/modified rows per second; excludes snapshots                                                                         |
| `metrics.stages.transport_decode`               | Changed-cell copying **and** full-index reconciliation                                                                             |
| `metrics.stages.reconcile`                      | Subset of transport cost: full-index read and survivor matching                                                                    |
| `metrics.stages.arena_apply` / `sync_upload`    | Storage/topology and GPU synchronization costs                                                                                     |
| `metrics.stages.input_to_completion`            | Handled input to GPU completion, not display presentation                                                                          |
| `startup.first_paint_ms`                        | Model construction to first GPU-completed data frame                                                                               |
| `startup.figure_open_to_completed_ms`           | Console assignment to observed first completed frame                                                                               |
| `startup.startup_ms`                            | First-occurrence model/spec/fetch/subscribe/receive/decode/apply/device/submit/complete milestones, relative to model construction |
| `startup.stages.{marks,keys}_snapshot_column_*` | Initial per-column public-API extraction costs                                                                                     |
| `metrics.vram_mb`                               | Owned GPU buffer MiB; excludes swapchain, textures, and driver memory                                                              |
| `interaction`                                   | Browser rAF cadence/gaps and main-thread long tasks during zoom                                                                    |

Percentiles retain at most 4096 timing samples; aggregate counts, means, and
maxima cover the whole measurement window. `pick_ms` is mean end-to-end GPU
pick/readback latency (null if no pick was requested); `stages.hover_lookup`
records hit lookup separately, including full decoded payloads. Index activation
and DOM updates also affect RAF gaps/long tasks. Ingestion totals can include queued source updates crossing
the measurement boundary; they are not a source-generation-rate certificate.

The **Performance** button is hidden by default. Set `performance_hud=True`
on a chart (or via `figure.update`) to expose the opt-in live HUD. Clicking it
enables profiling. Closing
it stops polling and restores the previous profiling state. Startup latency is
unavailable if profiling began after first paint. Add `?sonarBenchmark=1` to the
IDE URL to profile startup as well; `sonar:benchmark` provides a narrow DOM
read/reset hook, not the planned general figure-inspection API.

### Regression gates versus performance targets

```sh
npm run benchmark --workspace=@deephaven/js-plugin-sonar -- \
  --compare /absolute/baseline.json /absolute/candidate.json
```

Comparison requires identical workloads and environments. It fails above 20%
startup or CPU-frame cost increase or ingestion throughput decrease; static scenarios skip
the ingestion gate. [Benchmark CI](../../.github/workflows/benchmark-sonar.yml)
runs real million-row line/scatter widgets on explicitly labeled software
rendering, measures for 60 seconds, and compares against the previous successful
main-branch baseline. The first run calibrates; PR runs never promote a baseline.
Local end-to-end scenarios are verified; the GitHub workflow itself has not yet
been executed.

`--assert-targets` is separate: it requires the **exact** 10M-row/200-group/
100k-row/s `line_by` workload at 60 completed fps, CPU <= 4 ms, ingestion >= 100k
rows/s, or a static 1M-row scatter with observed first paint below 500 ms.
For `zoom_lod`, it requires exactly 50M rows, one group, configured 1,000 source
rows/s and at least ten seconds; actual raw and aggregate delivery; raw rows
within budget; at least 60 completed fps overall and at every observed level;
no errors; and no animation-frame gap above 1/60 s. A coarse-only run cannot
pass. Smaller workloads and software adapters cannot pass this certification.

**These hardware targets remain unmet/unverified.** Apple M1 Max (Metal) testing
of 1M rows, 40 traces, 10k rows/s and concurrent zoom measured approximately
44-50 completed fps, 4-5 ms GPU time and 0.75-0.9 ms mean CPU frame time, but roughly
200–370 ms main-thread update stalls and ~25-26 s initial load. A 250 ms subscription interval
fell to ~2.5 fps because full-index scans and startup backlog overwhelmed the
browser. Native event data cannot safely be retained for deferred cell reads.
Static native 1M scatter zoom reached about 77 fps, but first paint took 20.4 s;
the strict 500 ms startup gate correctly failed.
Sonar therefore keeps the correct public-API transport and documents its limit.
Custom transport, upstream API changes and native storage/decoder repairs are
out of scope for now. Supported-API setup, chart-side downsampling/LOD and
plotting-owned storage/rendering optimizations remain in scope. Workers may move
Sonar-owned plotting work, but are not a promise to repair native ingestion.
End-to-end measurements and the existing strict `--assert-targets` checks remain
diagnostics; unmet external-delivery-dependent targets are deferred, not passed.

PR7a adds a dedicated first-snapshot arena initializer and uses one complete
positional viewport subscription per **explicitly immutable** table. It still
loads every row; this is not downsampling or a visible-window approximation.
Refreshing tables retain the existing full-table, physical-key delta path;
unknown refreshing status also uses that path. There remain exactly two
steady-state data subscriptions. Later replacement snapshots retain identity
diffing rather than rebuilding the arena.

On the same M1 Max/Chromium 147/Deephaven 42.7 setup, a fresh native 1M-row static
scatter improved from **18.61 s to 8.71 s** model-to-first-completed-frame:
initial extraction fell from **9.39 s to 1.76 s**, and arena application from
**0.96 s to 0.66 s**. These are individual runs, not a statistical guarantee.
About **6.10 s still elapsed before the marks event** (server, transfer and native
JS API materialization combined). PR7a's low-single-digit startup goal is **not
met**, nor does this static-table optimization establish faster ticking startup.
Public full-table reads expose individual cells, not typed-array chunks. Sonar
does not plan to replace that infrastructure: its optimization boundary is
responsible supported-API data setup/extraction and the plotting path after
delivery. Continue reporting external costs separately; a worker or renderer
optimization does not remove that bottleneck.

A repeat static run measured **8.72 s**. The final native 1M-row/40-group
`line_by` run at 10k source rows/s measured **19.98 s** startup and **44.8
completed fps** during five seconds of concurrent zoom, with eight delta
batches applied and no browser errors. This verifies the retained ticking
path, not a ticking-startup speedup; longer runs are needed for certification.

## Development

From the activated repository environment:

```sh
python tools/gen_charts.py
python tools/gen_charts.py --check
python tools/plugin_builder.py --js --install sonar
npm run test:unit -- --testPathPattern="plugins/sonar" --runInBand
npm run build --workspace=@deephaven/js-plugin-sonar
npm run test:renderer --workspace=@deephaven/js-plugin-sonar
cd plugins/sonar
tox -e py3.10,py3.12
```

Use `--reinstall` instead of `--install` after the first installation.

Tests use a local embedded engine (no listening server), cover real ticking
updates and golden schemas for every shortcut. Tox also runs strict mypy and
the plugin's ruff limits. The generator and tests enforce the 400-line
handwritten-module limit; generated files are exempt. Every function, including
private helpers and tests, has a concise purpose docstring enforced by an AST test.

JS tests run the model without DOM/GPU state, consume the Python golden specs,
and share a transport-conformance suite with future adapters. Built-in arena
benchmarks gate complete 10,000-row add/modify/remove batches at 50 ms each,
including dirty-range output. These measure storage work, not JS API copying,
row-key reconciliation, network throughput, rendering, or frame rate.

Standalone Playwright tests exercise real WebGPU pixels, ticking Cartesian marks,
exact inside/outside geometry checks, horizontal bars, step/spline paths, grouped ticking lines,
precise integer/time and large-offset double coordinates, unavailable WebGPU,
zoom/pan/reset, resize, CSS invalidation, device recovery, GPU profiling during
ticks/zoom, and circular rolling geometry against fresh-buffer reference pixels.
They run against
a dedicated Vite fixture, not a live engine.

The opt-in raw-renderer measurement is:

```sh
SONAR_HARDWARE_GPU=1 SONAR_PERFORMANCE=1 \
  npm run test:renderer --workspace=@deephaven/js-plugin-sonar \
  -- --grep="measures the PR 3"
```

It defaults to 10 million rows/200 groups (`SONAR_ROWS` overrides rows), gates
60 completed frames/s and approximately 10k modified rows/s, and rejects software
adapters before allocating that workload. It is not PR 4's end-to-end benchmark.
Headless native hardware was unavailable during PR 3 validation: unforced
headless Chromium reported SwiftShader. PR4 found native Metal in headed Chrome.
An earlier 1M-row software run measured 0.061 fps and
19.6 s initialization; this is **not** evidence that the hardware target is met.
The 10M-row/60fps acceptance item remains unverified.
