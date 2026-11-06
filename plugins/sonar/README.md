# Sonar

Deephaven-native plotting foundation. This package constructs versioned figure
specifications and two ticking transport tables. **It does not render charts yet.**
Requires Python 3.10 or newer.
The JavaScript model and WebGPU renderer are subsequent PRs in the
[Sonar plan](../../plans/sonar.md).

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
- Row identity is `(Layer, RowIdHi, RowIdLo)`. Default ids are engine-assigned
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
- Registration exports one spec and exactly two table references using a
  fetch-only Python object type. No JS plugin is registered until JS assets
  exist. The later message stream preserves this spec/table contract.

## Development

From the activated repository environment:

```sh
python tools/gen_charts.py
python tools/gen_charts.py --check
cd plugins/sonar
tox -e py3.12
```

Tests use a local embedded engine (no listening server), cover real ticking
updates and golden schemas for every shortcut. Tox also runs strict mypy and
the plugin's ruff limits. The generator and tests enforce the 400-line
handwritten-module limit; generated files are exempt. Every function, including
private helpers and tests, has a concise purpose docstring enforced by an AST test.
