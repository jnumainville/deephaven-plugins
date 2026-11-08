/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { StyleEncoding, STYLE_NAMES } from '../render/StyleEncoding';
import { writeStyleUniforms } from '../render/StyleUniforms';
import { GroupStyles } from '../render/GroupStyles';
import type { SonarTheme } from '../render/Backend';
import type { Json, Layer } from '../spec/sonar-spec';
import { marks, keys, spec } from './fixtures';

const theme: SonarTheme = {
  background: [1, 1, 1, 1],
  foreground: 'black',
  grid: 'gray',
  palette: [
    [1, 0, 0, 1],
    [0, 0, 1, 1],
  ],
  font: '12px sans-serif',
  lineWidth: 2,
  pointRadius: 3,
};

it.each([false, true])(
  'applies persistence to every automatic style and explicit sequence (%s)',
  persistent => {
    const current = scene({ by_style: [...STYLE_NAMES] });
    const ids = [BigInt(11), BigInt(21)];
    current.dictionary.apply({
      type: 'snapshot',
      rows: keys(ids.map(id => ({ id }))),
    });
    const assignments = new GroupStyles(current.dictionary);
    const groups = ids.map((group, i) => ({
      id: `0/0/${group}`,
      layer: 0,
      group,
      point: true,
      palette: i,
      slots: [0],
    }));
    assignments.update(groups, persistent);
    current.encoding.groupSlots = assignments.slots;
    const before = new Map(
      STYLE_NAMES.filter(name => name !== 'color').map(name => [
        name,
        current.encoding.group(name, ids[1], 0),
      ])
    );
    const sequences = scene(
      Object.fromEntries(
        STYLE_NAMES.map(name => [
          `${name}_sequence`,
          name === 'color' ? ['red', 'blue'] : [1, 2],
        ])
      )
    );
    sequences.encoding.groupSlots = assignments.slots;
    assignments.update(groups.slice(1), persistent);
    const expectedColor = persistent ? 'blue' : 'red';
    const expectedNumber = persistent ? 2 : 1;
    for (const name of STYLE_NAMES) {
      expect(sequences.encoding.group(name, ids[1], 0)).toBe(
        name === 'color' ? expectedColor : expectedNumber
      );
      if (name !== 'color') {
        const after = current.encoding.group(name, ids[1], 0);
        if (persistent) expect(after).toBe(before.get(name));
        else expect(after).not.toBe(before.get(name));
      }
    }
    assignments.update(groups, persistent);
    for (const [name, value] of before) {
      expect(current.encoding.group(name, ids[1], 0)).toBe(value);
    }
    const row = keys([{ id: ids[1], row: 1 }]);
    current.dictionary.apply({
      type: 'delta',
      added: keys([]),
      modified: {
        ...row,
        columns: new Map([...row.columns, ['Style_size', Float64Array.of(15)]]),
      },
      removed: new Float64Array(),
    });
    expect(current.encoding.group('size', ids[1], 0)).toBe(15);
  }
);

/** Build group styling with no per-row styling channels or buffers. */
function scene(options: Record<string, Json> = {}) {
  const layer: Layer = { ...spec().layers[0], by: ['Sym'], options };
  const arena = new MarkArena({ ...spec(), layers: [layer] });
  arena.apply({ type: 'snapshot', rows: marks([{ id: BigInt(1) }]) });
  arena.takeChanges();
  const dictionary = new KeyIndex();
  const encoding = new StyleEncoding(layer, arena, dictionary);
  /** Read the exact production shader uniform layout for one group. */
  const uniform = (id: bigint) => {
    const buffer = new ArrayBuffer(304);
    writeStyleUniforms(
      new Float32Array(buffer),
      new Uint32Array(buffer),
      {
        id: String(id),
        layer: layer.id,
        group: id,
        grouped: true,
        palette: dictionary.paletteSlot(id) ?? Number(id - BigInt(1)),
        slots: [0],
        point: true,
      },
      {
        x: layer.channels.x,
        y: layer.channels.y,
        xCategories: new Map(),
        yCategories: new Map(),
        style: encoding,
      },
      theme,
      1
    );
    return {
      floats: new Float32Array(buffer),
      integers: new Uint32Array(buffer),
    };
  };
  return { arena, dictionary, encoding, uniform };
}

it('preserves default group colors, disables them explicitly and allocates no row styling', () => {
  const plain = scene();
  expect([...plain.uniform(BigInt(1)).floats.slice(20, 24)]).toEqual([
    1, 0, 0, 1,
  ]);
  expect([...plain.uniform(BigInt(2)).floats.slice(20, 24)]).toEqual([
    0, 0, 1, 1,
  ]);
  const disabled = scene({ by_style: [] });
  expect([...disabled.uniform(BigInt(1)).floats.slice(20, 24)]).toEqual([
    ...disabled.uniform(BigInt(2)).floats.slice(20, 24),
  ]);
  expect(disabled.encoding.hasRows).toBe(false);
  expect(disabled.encoding.bounds.size).toBe(0);
});

it('automatically distinguishes groups through shared assignment slots', () => {
  const options = { by_style: [...STYLE_NAMES] };
  const first = scene(options);
  const recreated = scene(options);
  first.dictionary.apply({
    type: 'snapshot',
    rows: keys([{ id: BigInt(1) }, { id: BigInt(2) }]),
  });
  recreated.dictionary.apply({
    type: 'snapshot',
    rows: keys([{ id: BigInt(2) }, { id: BigInt(1) }]),
  });
  first.encoding.groupSlots = new Map([
    [BigInt(1), 0],
    [BigInt(2), 1],
  ]);
  recreated.encoding.groupSlots = first.encoding.groupSlots;
  for (const name of STYLE_NAMES.filter(value => value !== 'color')) {
    expect(first.encoding.group(name, BigInt(1), 0)).toBe(
      recreated.encoding.group(name, BigInt(1), 0)
    );
    expect(first.encoding.group(name, BigInt(1), 0)).not.toBe(
      first.encoding.group(name, BigInt(2), 0)
    );
  }
  first.dictionary.apply({ type: 'snapshot', rows: keys([{ id: BigInt(2) }]) });
  first.dictionary.apply({ type: 'snapshot', rows: keys([{ id: BigInt(1) }]) });
  expect(first.uniform(BigInt(1)).integers[59]).toBe(0);
  expect(first.uniform(BigInt(2)).integers[59]).toBe(1);
  expect(first.encoding.hasRows).toBe(false);
});

it('keeps explicit maps, literals, sequences and defaults above automatic styling', () => {
  const current = scene({
    by_style: [...STYLE_NAMES],
    symbol: 'diamond',
    size_default: 11,
    line_width_sequence: [6],
    color_map: { A: 'green' },
  });
  current.dictionary.apply({
    type: 'snapshot',
    rows: keys([{ id: BigInt(1), label: 'A' }]),
  });
  const result = current.uniform(BigInt(1));
  expect(result.floats[21]).toBeCloseTo(128 / 255);
  expect(result.floats[20]).toBe(0);
  expect(result.floats[22]).toBe(0);
  expect(result.integers[59]).toBe(2);
  expect(result.floats[18]).toBe(6);
  expect(result.floats[19]).toBe(11);
  const disabled = scene({
    by_style: [],
    color: 'blue',
    symbol_sequence: ['cross'],
  });
  expect([...disabled.uniform(BigInt(1)).floats.slice(20, 24)]).toEqual([
    0, 0, 1, 1,
  ]);
  expect(disabled.uniform(BigInt(1)).integers[59]).toBe(4);
});

it('applies sparse multi-style keys deltas and clears deleted/null overrides without row changes', () => {
  const current = scene({
    style_keys: true,
    by_style: ['symbol'],
    color: 'red',
  });
  const row = keys([{ id: BigInt(7), label: 'A' }]);
  const columns = new Map(row.columns);
  columns.set('Style_color', ['blue']);
  columns.set('Style_size', Float64Array.from([8]));
  columns.set('Style_symbol', ['square']);
  current.dictionary.apply({
    type: 'delta',
    added: { ...row, columns },
    modified: keys([]),
    removed: new Float64Array(),
  });
  current.encoding.update(current.arena.takeChanges());
  const styled = current.uniform(BigInt(7));
  expect([...styled.floats.slice(20, 24)]).toEqual([0, 0, 1, 1]);
  expect(styled.floats[19]).toBe(8);
  expect(styled.integers[59]).toBe(1);
  expect(styled.integers[75] & 3).toBe(3);
  columns.set('Style_color', [null]);
  columns.set('Style_size', Float64Array.from([NaN]));
  columns.set('Style_symbol', [null]);
  current.dictionary.apply({
    type: 'delta',
    added: keys([]),
    modified: { ...row, columns },
    removed: new Float64Array(),
  });
  expect([...current.uniform(BigInt(7)).floats.slice(20, 24)]).toEqual([
    1, 0, 0, 1,
  ]);
  expect(current.uniform(BigInt(7)).integers[75]).toBe(0);
  current.dictionary.apply({
    type: 'delta',
    added: keys([]),
    modified: keys([]),
    removed: Float64Array.from([0]),
  });
  expect(current.encoding.ranges).toEqual([]);
  expect(current.arena.takeChanges().columns.size).toBe(0);
  expect(current.encoding.hasRows).toBe(false);
});
