/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { SonarRenderer } from '../render/SonarRenderer';
import type { Backend } from '../render/Backend';
import {
  MarkSpacing,
  connectedSlots,
  validateMarkChannels,
} from '../render/MarkChannels';
import { primitiveCount } from '../render/MarkProgram';
import { delta, marks, spec } from './fixtures';

it('keeps line spacing lazy and preserves integer spacing above the safe-double range', () => {
  const value = spec();
  const arena = new MarkArena(value);
  arena.apply({
    type: 'snapshot',
    rows: marks([
      { id: BigInt(1), x: BigInt('9007199254740993') },
      { id: BigInt(2), x: BigInt('9007199254740995') },
    ]),
  });
  const changes = arena.takeChanges();
  const spacing = new MarkSpacing();
  expect(spacing.forLayer(arena, value.layers[0], changes)).toEqual([1, 1]);
  expect(
    spacing.forLayer(arena, { ...value.layers[0], mark: 'bar' }, changes)
  ).toEqual([2, 1]);
});

it('uses financial extrema and area baselines in autorange, not only a primary y column', () => {
  const value = spec();
  const financial = {
    ...value,
    layers: [
      {
        ...value.layers[0],
        mark: 'ohlc',
        channels: {
          x: value.layers[0].channels.x,
          high: value.layers[0].channels.y,
          low: { ...value.layers[0].channels.y, slot: 'F1' },
          open: { ...value.layers[0].channels.y, slot: 'F2' },
          close: { ...value.layers[0].channels.y, slot: 'F3' },
        },
      },
    ],
  };
  const arena = new MarkArena(financial);
  const rows = marks([{ id: BigInt(1), x: BigInt(1), y: 20 }]);
  const columns = new Map(rows.columns);
  columns.set('F1', Float64Array.from([-10]));
  columns.set('F2', Float64Array.from([5]));
  columns.set('F3', Float64Array.from([7]));
  arena.apply({ type: 'snapshot', rows: { ...rows, columns } });
  const backend: jest.Mocked<Backend> = {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  };
  const renderer = new SonarRenderer(financial, arena, new KeyIndex(), backend);
  renderer.sync();
  const y = renderer.chartAxes().find(axis => axis.dimension === 'y')?.scale;
  expect(y).toBeDefined();
  expect(Number(y?.origin) + Number(y?.min)).toBeLessThan(-10);
  expect(Number(y?.origin) + Number(y?.max)).toBeGreaterThan(20);
  expect(backend.sync.mock.calls[0][3][0].point).toBe(true);
});

it('connects gaps only on request and refreshes null membership on value-only ticks', () => {
  const value = spec();
  const layer = { ...value.layers[0], options: { connect_gaps: true } };
  const arena = new MarkArena(value);
  arena.apply({
    type: 'snapshot',
    rows: marks([
      { id: BigInt(1), y: 1 },
      { id: BigInt(2), y: NaN },
      { id: BigInt(3), y: 3 },
    ]),
  });
  expect(connectedSlots(arena, value.layers[0], [0, 1, 2])).toEqual([0, 1, 2]);
  expect(connectedSlots(arena, layer, [0, 1, 2])).toEqual([0, 2]);
  const backend: jest.Mocked<Backend> = {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  };
  const renderer = new SonarRenderer(
    { ...value, layers: [layer] },
    arena,
    new KeyIndex(),
    backend
  );
  renderer.sync();
  arena.apply(delta(marks([]), marks([{ id: BigInt(2), key: 1, y: 2 }])));
  renderer.sync();
  expect(backend.sync.mock.calls[1][3][0].slots).toEqual([0, 1, 2]);
});

it('expands steps, splines and price rows into bounded primitives', () => {
  expect(primitiveCount('line', 'hv')).toBe(2);
  expect(primitiveCount('line', 'vh')).toBe(2);
  expect(primitiveCount('line', 'hvh')).toBe(3);
  expect(primitiveCount('line', 'spline')).toBe(16);
  expect(primitiveCount('ohlc')).toBe(3);
  expect(primitiveCount('candlestick')).toBe(2);
  expect(primitiveCount('bar')).toBe(1);
});

it('rejects imported marks missing endpoints and unsupported path shapes', () => {
  const layer = spec().layers[0];
  for (const mark of [
    'bar',
    'area',
    'ohlc',
    'candlestick',
    'heatmap',
    'rect',
  ]) {
    expect(() => validateMarkChannels({ ...layer, mark })).toThrow(
      'MISSING_CHANNEL'
    );
  }
  expect(() =>
    validateMarkChannels({ ...layer, options: { line_shape: 'bogus' } })
  ).toThrow('INVALID_OPTION');
});
