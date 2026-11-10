/** @jest-environment node */
import { legendState } from '../chart/LegendState';
import { KeyIndex } from '../model/KeyIndex';
import { MarkArena } from '../model/MarkArena';
import { SonarRenderer } from '../render/SonarRenderer';
import type { Backend, SonarTheme } from '../render/Backend';
import type { Json } from '../spec/sonar-spec';
import { keys, marks, spec } from './fixtures';

const theme: SonarTheme = {
  background: [1, 1, 1, 1],
  grid: 'gray',
  foreground: 'black',
  palette: [[1, 0, 0, 1]],
  lineWidth: 2,
  pointRadius: 3,
  font: '12px sans-serif',
};

it.each([
  [{ last_value_labels: true }, {}, {}],
  [{ last_value_labels: true, legend_stats: ['count'] }, {}, { count: '2' }],
  [{ last_value_labels: true, legend_stats: ['last'] }, {}, { last: '9' }],
  [{ last_value_labels: true }, { legend_stats: ['last'] }, { last: '9' }],
  [
    { last_value_labels: true, legend_stats: [] },
    { legend_stats: ['last'] },
    {},
  ],
])(
  'shows only explicit effective legend statistics (%j / %j)',
  (options, layerOptions, expected) => {
    const base = spec();
    const value = {
      ...base,
      options: { ...base.options, ...options } as Record<string, Json>,
      layers: base.layers.map(layer => ({
        ...layer,
        options: { ...layer.options, ...layerOptions } as Record<string, Json>,
      })),
    };
    const arena = new MarkArena(value);
    const index = new KeyIndex();
    const batch = keys([{ id: BigInt(7) }]);
    index.apply({
      type: 'snapshot',
      rows: {
        ...batch,
        columns: new Map([
          ...batch.columns,
          ['Stat_last', ['9']],
          ['Stat_count', ['2']],
        ]),
      },
    });
    arena.apply({ type: 'snapshot', rows: marks([{ id: BigInt(1), y: 9 }]) });
    const backend: Backend = {
      sync: jest.fn(),
      draw: jest.fn(),
      dispose: jest.fn(),
    };
    const renderer = new SonarRenderer(value, arena, index, backend);
    renderer.sync();
    const hit = jest.fn(() => undefined);
    const [item] = legendState(
      renderer,
      index,
      value,
      theme,
      hit,
      (_axis, raw) => String(raw)
    );

    expect(item.stats).toEqual(expected);
    expect(hit).toHaveBeenCalledWith(0);
    expect(index.group(0, BigInt(7))?.stats.last).toBe('9');
    renderer.dispose();
  }
);

it('uses the rendered numeric ramp, but lets a live group-color override replace it', () => {
  const value = spec();
  const layer = value.layers[0];
  layer.channels.color = layer.channels.y;
  layer.options.color_scale = ['red', 'blue'];
  const arena = new MarkArena(value);
  const index = new KeyIndex();
  const batch = keys([{ id: BigInt(7) }]);
  index.apply({ type: 'snapshot', rows: batch });
  arena.apply({ type: 'snapshot', rows: marks([{ id: BigInt(1), y: 9 }]) });
  const renderer = new SonarRenderer(value, arena, index, {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  });
  renderer.sync();
  const read = () =>
    legendState(
      renderer,
      index,
      value,
      theme,
      () => undefined,
      (_axis, raw) => String(raw)
    )[0];
  expect(read().background).toBe('linear-gradient(to right, red,blue)');
  index.apply({
    type: 'snapshot',
    rows: {
      ...batch,
      columns: new Map([...batch.columns, ['Style_color', ['green']]]),
    },
  });
  expect(read().background).toBeUndefined();
  expect(read().color).toBe('rgba(0,128,0,1)');
  renderer.dispose();
});
