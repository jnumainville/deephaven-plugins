# Sonar

Deephaven-native plotting foundation. Python constructs versioned figure
specifications and two ticking transport tables; the JavaScript plugin ingests
their deltas into a DOM-free model. **It does not render charts yet.** The widget
shows model readiness, not a plot. Requires Python 3.10 or newer.
The WebGPU renderer is PR 3 in the [Sonar plan](../../plans/sonar.md).

```python
from deephaven import time_table
import deephaven.plot.sonar as sn

prices = time_table("PT0.1s").update(["Price=100 + sin(ii / 10.0)", "Volume=ii % 100"])
price = sn.line(prices, x="Timestamp", y="Price")
volume = sn.bar(prices, x="Timestamp", y="Volume")
figure = (price / volume).update(title="Prices and volume")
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
  axis rendering/calendars/follow behavior arrive in later PRs.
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
- `SonarView.tsx`: loading, explicit errors, and model-ready status; no renderer.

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
explicitly rejected. Rendering, GPU writes, interaction/selection UI, palettes
on screen, and generated LOD remain later PRs.

## Development

From the activated repository environment:

```sh
python tools/gen_charts.py
python tools/gen_charts.py --check
python tools/plugin_builder.py --js --install sonar
npm run test:unit -- --testPathPattern="plugins/sonar" --runInBand
npm run build --workspace=@deephaven/js-plugin-sonar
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
