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
function setup(options = {}) {
  const base = spec();
  const value = { ...base, options: { ...base.options, ...options } };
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

it('reserves measured legend/last-label lanes and forwards uniform-only dimming', () => {
  const { renderer, arena, backend } = setup({
    legend: 'right',
    legend_dim_opacity: 0.8,
  });

  arena.apply({ type: 'snapshot', rows: marks([{ id: BigInt(1) }]) });
  renderer.sync();
  renderer.chromeMeasurements = {
    legendWidth: 230,
    legendHeight: 74,
    lastWidth: 90,
    colorbarWidth: 0,
  };
  renderer.highlighted = 'another-group';
  renderer.draw(800, 400, 1, theme);
  const frame = backend.draw.mock.calls[0][2][0];
  expect(frame.dimOpacity).toBe(0.8);
  expect(frame.highlighted).toBe('another-group');
  expect(
    frame.viewport.x + frame.viewport.width + 90 + 230
  ).toBeLessThanOrEqual(800);
  expect(backend.sync).toHaveBeenCalledTimes(1);
});

it.each(['visible', 'persistent'])(
  'updates drawn color slots without reuploading geometry (%s)',
  assignment => {
    const { renderer, arena, index, backend } = setup({
      style_persistent: assignment === 'persistent',
    });
    index.apply({
      type: 'snapshot',
      rows: keys([{ id: BigInt(7) }, { id: BigInt(17) }, { id: BigInt(27) }]),
    });
    arena.apply({
      type: 'snapshot',
      rows: marks([
        { id: BigInt(1), group: BigInt(7) },
        { id: BigInt(2), group: BigInt(17) },
        { id: BigInt(3), group: BigInt(27) },
      ]),
    });
    renderer.sync();
    renderer.draw(800, 400, 1, theme);
    expect([...renderer.assignments.slots.values()]).toEqual([0, 1, 2]);
    renderer.hidden.add('0/0/7');
    renderer.draw(800, 400, 1, theme);
    expect(renderer.assignments.slots.get(BigInt(17))).toBe(1);
    expect(renderer.assignments.slots.get(BigInt(27))).toBe(2);
    expect(backend.sync).toHaveBeenCalledTimes(1);
    arena.apply(delta(marks([]), marks([]), [0]));
    renderer.sync();
    renderer.draw(800, 400, 1, theme);
    expect(renderer.assignments.slots.has(BigInt(7))).toBe(false);
    expect(renderer.assignments.slots.get(BigInt(17))).toBe(
      assignment === 'persistent' ? 1 : 0
    );
  }
);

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
