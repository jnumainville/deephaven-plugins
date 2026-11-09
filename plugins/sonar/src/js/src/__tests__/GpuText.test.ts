/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { StyleEncoding } from '../render/StyleEncoding';
import { GpuText } from '../render/GpuText';
import type { SonarTheme, DrawGroup } from '../render/Backend';
import type { ColumnData } from '../transport/DeltaSource';
import { marks, keys, spec, delta } from './fixtures';

/** Exercise packed text with actual arena identities and category dictionaries. */
function fixture() {
  const original = spec();
  const layer = {
    ...original.layers[0],
    mark: 'text',
    channels: {
      ...original.layers[0].channels,
      text: {
        column: 'Label',
        slot: 'C0',
        type: 'cat' as const,
        dtype: 'java.lang.String',
      },
    },
    options: {},
  };
  const arena = new MarkArena({ ...original, layers: [layer] });
  const dictionary = new KeyIndex();
  dictionary.apply({
    type: 'snapshot',
    rows: keys([
      { kind: 1, axis: '@text', id: BigInt(101), label: 'entry' },
      { kind: 1, axis: '@text', id: BigInt(102), label: 'exit' },
    ]),
  });
  const rows = marks([{ id: BigInt(1) }, { id: BigInt(2) }]);
  const columns = new Map<string, ColumnData>(rows.columns);
  columns.set('C0', BigInt64Array.from([BigInt(101), BigInt(101)]));
  arena.apply({ type: 'snapshot', rows: { ...rows, columns } });
  const style = new StyleEncoding(layer, arena, dictionary);
  style.update(arena.takeChanges());
  const resolveText = jest.fn(() => ({
    width: 3,
    height: 1,
    scale: 1,
    pixels: Uint8Array.from([255, 0, 128]),
  }));
  const theme: SonarTheme = {
    background: [1, 1, 1, 1],
    palette: [[1, 0, 0, 1]],
    foreground: 'black',
    grid: 'gray',
    lineWidth: 2,
    pointRadius: 3,
    font: '12px sans-serif',
    resolveText,
  };
  const groups: DrawGroup[] = [
    { id: '0/0/7', layer: 0, point: true, palette: 0, slots: [0, 1] },
  ];
  /** Make complete batches while varying only the requested text or numeric payload. */
  const batch = (count: number, y = 1, id = BigInt(101)) => {
    const result = marks(
      Array.from({ length: count }, (_, i) => ({ id: BigInt(i + 1), y }))
    );
    const values = new Map<string, ColumnData>(result.columns);
    values.set(
      'C0',
      BigInt64Array.from({ length: count }, () => id)
    );
    return { ...result, columns: values };
  };
  return { arena, dictionary, style, resolveText, theme, groups, batch };
}

it('deduplicates shaped strings and packs coverage as exact finite floats', () => {
  const { style, resolveText, theme, groups } = fixture();
  const text = new GpuText();
  text.sync(style, theme, groups, 1_000_000);
  expect(resolveText).toHaveBeenCalledTimes(1);
  const start = style.arena.active.length;
  expect(text.data[2]).toBe(start);
  expect(text.data[10]).toBe(start);
  expect(text.data[start * 8]).toBe(255 + 128 * 65536);
  expect([...text.data].every(Number.isFinite)).toBe(true);
});

it('does no label work for coordinate ticks and updates changed category values', () => {
  const { arena, style, resolveText, theme, groups, batch } = fixture();
  const text = new GpuText();
  text.sync(style, theme, groups, 1_000_000);
  const { data } = text;
  arena.apply(delta(batch(0), batch(1, 10)));
  style.update(arena.takeChanges());
  text.sync(style, theme, groups, 1_000_000);
  expect(text.data).toBe(data);
  expect(resolveText).toHaveBeenCalledTimes(1);
  arena.apply(delta(batch(0), batch(1, 10, BigInt(102))));
  style.update(arena.takeChanges());
  text.sync(style, theme, groups, 1_000_000);
  expect(resolveText).toHaveBeenCalledTimes(2);
  expect(resolveText).toHaveBeenLastCalledWith('exit', '12px sans-serif');
  expect(text.data).not.toBe(data);
});

it('fails explicitly when annotation storage exceeds the actual device budget', () => {
  const { style, theme, groups } = fixture();
  expect(() => new GpuText().sync(style, theme, groups, 16)).toThrow(
    'VRAM_BUDGET'
  );
});
