# Sonar

Deephaven-native WebGPU plotting. Python constructs versioned figure specifications
and two ticking transport tables; the JavaScript plugin renders single-pane
Cartesian **line and scatter** charts from their deltas. Requires Python 3.10
or newer and a WebGPU-capable browser. Other marks, recursive layouts, generated
LOD, and richer interaction remain later PRs in the [Sonar plan](../../plans/sonar.md).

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
  `histogram`, `heatmap`. Histogram binning and other mark-specific transforms
  arrive with the marks PR; the foundation exports their input channels.
- Generic: `sn.mark(source, "custom", channels={"x": "Ts", "radius": "Radius"})`.
- Sources: Deephaven `Table` and `PartitionedTable`, pandas, Arrow, objects
  exposing `to_arrow()` (including Polars), NumPy with `columns=`, dicts of
  sequences, and lists of records. Partitioned keys automatically join `by`.
- `+` / `sn.layer`: overlay; `/` / `sn.stack`: vertical composition;
  `|` / `sn.beside`: horizontal composition. Arbitrary nesting is represented
  immediately; browser layout arrives separately. Pane overlays broadcast over
  trees; incompatible shapes/coordinate systems superimpose.
- `update`, `update_axes`, `update_layers`, and `update_panes` return new values.
  Layer selectors accept an index, mark name, or predicate over a `Layer`.
  `update_layers(kind="line", y="OtherColumn")` rewires source columns.
- Axis configuration: `x_axis=sn.axis(...)`, `y_axis="volume"` and
  `update(axes={"volume": {"side": "right"}})`. Axis metadata is preserved;
  compatible named axes render on any side; calendars and follow behavior
  arrive in later PRs.
- Style, streaming, interaction and transform options are JSON metadata in
  this foundation, not implemented renderer features. Runtime group style maps,
  rules, and callbacks arrive in their respective PRs.
- `spec` reads return detached JSON dictionaries. Assigning `figure.spec`
  validates a replacement; use `from_spec` to construct a separate value.
- `close()` is idempotent and releases this figure's exports. Composed and
  restored figures retain their own references. Client disconnect must not
  close a shared figure.

## Transport v1

The [JSON Schema](src/deephaven/plot/sonar/schema/sonar-spec.v1.json) and
[TypeScript interfaces](src/deephaven/plot/sonar/schema/sonar-spec.v1.ts) are
generated from frozen Python spec dataclasses. Unknown structural fields and
unsupported versions are rejected; extensible `options` dictionaries carry
feature metadata.

Exactly two tables cross the export boundary, regardless of composition size.
Internal per-layer engine tables are merged; no Python per-tick listener,
per-layer client subscription, or per-row Python callback is used.

| Table | Columns |
| --- | --- |
| `marks` | `Layer` int, `GroupId` long, `Lod` int, `RowIdHi`/`RowIdLo` int; typed channel slots |
| `keys` | `Kind` int (0 group, 1 category), `Layer` int, `Axis` string, `Id` long, `Key` string, `Label` string, `Order` long; `B0…` nullable strings |

- Slots: `F0…` double, `I0Hi`/`I0Lo` int pairs, `C0…` long category ids.
  Slots are reused across layers: width is the maximum per-type channel count
  in a layer, not the sum. Either coordinate may carry any scalar type.
- `B0…` hold display values for the `by` columns named/typed in each layer's
  spec. This avoids reserved-name and heterogeneous-type conflicts between
  layers; `Key` preserves the typed value tuple, including nulls.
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
- Only raw level zero is generated now. Supplied additional LOD rows/spec levels
  roundtrip through `from_spec` without extra exported tables.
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
reconnection is not implemented. Client commands and live spec patches are
explicitly rejected. Selection/hover/legend UI, channel-driven styles, and
generated LOD remain later PRs.

## Renderer and browser boundary

- [render/](src/js/src/render/) is DOM-free. `SonarRenderer` resolves groups,
  cached block extrema, category ordering, named axes, and view transforms.
  `WebGpuBackend` owns persistent column/index/uniform buffers. Ticks upload
  changed coordinate ranges; value-only changes retain group geometry.
  Zoom/pan change uniforms, not coordinate payloads.
- One `GPUDevice` and compiled pipeline are shared across figures. Closing a
  chart releases its buffers, not that device. Device loss gets one recovery;
  subsequent loss, validation errors, missing WebGPU, and resource limits
  produce explicit errors. Terminal widget errors close its transport resources.
- [chart/](src/js/src/chart/) owns DOM axes, user formatting, CSS, resize,
  pointer input, and coalesced frame scheduling; idle charts have no frame loop.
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

Standalone Playwright tests exercise real WebGPU pixels, grouped ticking lines,
precise integer/time and large-offset double coordinates, unavailable WebGPU,
zoom/pan/reset, resize, CSS invalidation, and device recovery. They run against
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
Native hardware was unavailable during PR 3 validation: even unforced Chromium
reported SwiftShader. An earlier 1M-row software run measured 0.061 fps and
19.6 s initialization; this is **not** evidence that the hardware target is met.
The 10M-row/60fps acceptance item remains unverified.
