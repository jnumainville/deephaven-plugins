/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { SonarRenderer } from '../render/SonarRenderer';
import type { Backend, SonarTheme } from '../render/Backend';
import { delta, keys, marks, spec } from './fixtures';

const theme: SonarTheme = {
  background: [1, 1, 1, 1],
  grid: 'gray',
  foreground: 'black',
  palette: [[1, 0, 0, 1]],
  lineWidth: 2,
  pointRadius: 3,
  font: '12px sans-serif',
};

/** Drive the real coordinate model through a minimal backend acceptance seam. */
function setup() {
  const value = spec();
  const arena = new MarkArena(value);
  const index = new KeyIndex();
  const backend: jest.Mocked<Backend> = {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  };
  const renderer = new SonarRenderer(value, arena, index, backend);
  index.apply({ type: 'snapshot', rows: keys([{ id: BigInt(7) }]) });
  return { renderer, arena, index, backend };
}

it('uploads initial groups once and never rebuilds geometry for value-only ticks or navigation', () => {
  const { renderer, arena, backend } = setup();
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id: BigInt(1) }, { id: BigInt(2), y: 2 }]),
  });
  renderer.sync();
  expect(backend.sync.mock.calls[0][3][0].slots).toEqual([0, 1]);
  renderer.draw(600, 400, 2, theme);
  const first = backend.draw.mock.calls[0][2][0].x;
  renderer.navigate(0.5, 0.5, 0.5);
  renderer.draw(600, 400, 2, theme);
  const zoomed = backend.draw.mock.calls[1][2][0].x;
  expect(zoomed.max - zoomed.min).toBeCloseTo((first.max - first.min) / 2);
  expect(backend.sync).toHaveBeenCalledTimes(1);
  arena.apply(delta(marks([]), marks([{ id: BigInt(2), key: 1, y: 9 }])));
  renderer.sync();
  expect(backend.sync.mock.calls[1][3]).toEqual([]);
  renderer.draw(600, 400, 2, theme);
  expect(backend.draw.mock.calls[2][2][0].x).toEqual(zoomed);
  renderer.reset();
  renderer.draw(600, 400, 2, theme);
  expect(backend.draw.mock.calls[3][2][0].y.max).toBeGreaterThan(7);
  renderer.dispose();
  expect(backend.dispose).toHaveBeenCalledTimes(1);
});

it('diffs membership on removals and retains source ordering for line segments', () => {
  const { renderer, arena, backend } = setup();
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id: BigInt(1) }, { id: BigInt(2) }]),
  });
  renderer.sync();
  arena.apply(delta(marks([]), marks([]), [0]));
  renderer.sync();
  expect(backend.sync.mock.calls[1][3][0].slots).toEqual([1]);
});

it('renders categories from current display order, not hash magnitude or lifetime slots', () => {
  const value = spec();
  const channel = {
    ...value.layers[0].channels.x,
    type: 'cat' as const,
    slot: 'C0',
    dtype: 'java.lang.String',
  };
  const categorical = {
    ...value,
    layers: [
      {
        ...value.layers[0],
        channels: { ...value.layers[0].channels, x: channel },
      },
    ],
    panes: [
      {
        ...value.panes[0],
        axes: {
          ...value.panes[0].axes,
          x: { type: 'category' as const, side: null, options: {} },
        },
      },
    ],
  };
  const arena = new MarkArena(categorical);
  const index = new KeyIndex();
  const backend: jest.Mocked<Backend> = {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  };
  const renderer = new SonarRenderer(categorical, arena, index, backend);
  const batch = marks([{ id: BigInt(1) }, { id: BigInt(2) }]);
  const columns = new Map(batch.columns);
  columns.set('C0', BigInt64Array.of(BigInt(100), BigInt(200)));
  arena.apply({ type: 'snapshot', rows: { ...batch, columns } });
  index.apply({
    type: 'snapshot',
    rows: keys([
      { id: BigInt(100), kind: 1, axis: 'x', label: 'B', order: BigInt(1) },
      { id: BigInt(200), kind: 1, axis: 'x', label: 'A', order: BigInt(0) },
    ]),
  });
  renderer.sync();
  expect(
    renderer.chartAxes().find(axis => axis.id === 'x')?.categories
  ).toEqual(['A', 'B']);
  expect(
    backend.sync.mock.calls[0][2].get(0)?.xCategories.get(BigInt(100))
  ).toBe(1);
});

it('rejects future marks/layouts explicitly instead of drawing a misleading partial figure', () => {
  const value = spec();
  const arena = new MarkArena(value);
  const backend: jest.Mocked<Backend> = {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  };
  const index = new KeyIndex();
  expect(
    () =>
      new SonarRenderer(
        { ...value, layers: [{ ...value.layers[0], mark: 'mesh' }] },
        arena,
        index,
        backend
      )
  ).toThrow('UNSUPPORTED_MARK');
  expect(
    () =>
      new SonarRenderer(
        { ...value, layout: { ...value.layout, kind: 'vstack' } },
        arena,
        index,
        backend
      )
  ).toThrow('UNSUPPORTED_LAYOUT');
});
