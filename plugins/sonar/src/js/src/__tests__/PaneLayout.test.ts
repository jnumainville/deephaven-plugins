/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { SonarRenderer } from '../render/SonarRenderer';
import { paneAxisKey, paneLayout, uncovered } from '../render/PaneLayout';
import type { Backend } from '../render/Backend';
import type { Layout, Spec } from '../spec/sonar-spec';
import { delta, marks, spec } from './fixtures';

/** Reuse the producer's contract with independent per-pane layer identities. */
function layoutSpec(layout: Layout, count = 4): Spec {
  const base = spec();
  return {
    ...base,
    layout,
    options: { legend: false },
    panes: Array.from({ length: count }, (_, id) => ({
      ...base.panes[0],
      id: `p${id}`,
      layers: [id],
    })),
    layers: Array.from({ length: count }, (_, id) => ({
      ...base.layers[0],
      id,
    })),
  };
}

/** Construct a contract-shaped branch without hiding its sharing/weight choices. */
function branch(
  kind: Layout['kind'],
  children: Layout[],
  share = false,
  weights: number[] = []
): Layout {
  return {
    kind,
    pane: null,
    children,
    weights,
    share_x: share,
    share_y: false,
  };
}

/** Reference a leaf using the standard wire shape. */
function leaf(id: number): Layout {
  return { ...spec().layout, pane: `p${id}` };
}

/** Record backend submissions while exercising real incremental source bounds. */
function rendererFor(value: Spec) {
  const arena = new MarkArena(value);
  const backend: jest.Mocked<Backend> = {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  };
  const renderer = new SonarRenderer(value, arena, new KeyIndex(), backend);
  arena.apply({
    type: 'snapshot',
    rows: marks(
      value.layers.flatMap(layer => [
        {
          id: BigInt(1),
          layer: layer.id,
          x: BigInt(layer.id * 10),
          y: layer.id,
        },
        {
          id: BigInt(2),
          layer: layer.id,
          x: BigInt(layer.id * 10 + 5),
          y: layer.id + 1,
        },
      ])
    ),
  });
  renderer.sync();
  return { renderer, arena, backend };
}

it('tiles nested weighted stacks, broadcasts overlay children and positions fractional panes', () => {
  const value = layoutSpec(
    branch(
      'vstack',
      [branch('hstack', [leaf(0), leaf(1)], false, [1, 3]), leaf(2), leaf(3)],
      true,
      [2, 1, 1]
    )
  );
  const boxes = paneLayout(value, { x: 10, y: 20, width: 800, height: 400 });
  expect(boxes.get('p0')).toEqual({ x: 10, y: 20, width: 200, height: 200 });
  expect(boxes.get('p1')).toEqual({ x: 210, y: 20, width: 600, height: 200 });
  expect(boxes.get('p2')).toEqual({ x: 10, y: 220, width: 800, height: 100 });
  expect(boxes.get('p3')).toEqual({ x: 10, y: 320, width: 800, height: 100 });
  const positioned = {
    ...value,
    panes: value.panes.map((pane, i) =>
      i === 3 ? { ...pane, options: { rect: [0.5, 0.1, 0.4, 0.3] } } : pane
    ),
  };
  expect(
    paneLayout(positioned, { x: 0, y: 0, width: 1000, height: 500 }).get('p3')
  ).toEqual({ x: 500, y: 50, width: 400, height: 150 });
  expect(() =>
    paneLayout(
      { ...value, layout: { ...value.layout, weights: [0] } },
      { x: 0, y: 0, width: 100, height: 100 }
    )
  ).toThrow('INVALID_LAYOUT');
});

it('unions compatible shared domains once and keeps y navigation and ticking pane-local', () => {
  const value = layoutSpec(branch('vstack', [leaf(0), leaf(1)], true), 2);
  const { renderer, arena, backend } = rendererFor(value);
  const firstX = renderer.layerAxis(0, 'x');
  expect(renderer.layerAxis(1, 'x')).toBe(firstX);
  expect(firstX.layers).toHaveLength(2);
  expect(renderer.layerAxis(0, 'y')).not.toBe(renderer.layerAxis(1, 'y'));
  expect(
    renderer.chartAxes().filter(axis => axis.dimension === 'x' && axis.visible)
  ).toHaveLength(1);
  renderer.navigate(0.5, 0.5, 0.5, 0, 0, undefined, 'p0');
  expect(renderer.layerAxis(1, 'x').manual).toBe(firstX.manual);
  expect(renderer.layerAxis(0, 'y').manual).toBeDefined();
  expect(renderer.layerAxis(1, 'y').manual).toBeUndefined();
  const saved = firstX.manual;
  arena.apply(
    delta(
      marks([]),
      marks([{ id: BigInt(2), key: 3, layer: 1, x: BigInt(20), y: 40 }])
    )
  );
  renderer.sync();
  expect(firstX.manual).toBe(saved);
  expect(renderer.layerAxis(1, 'y').automatic.max).toBeGreaterThan(30);
  expect(backend.sync).toHaveBeenCalledTimes(2);
  expect(backend.sync.mock.calls[1][3]).toEqual([]);
  renderer.reset('p1');
  expect(firstX.manual).toBeUndefined();
  expect(renderer.layerAxis(0, 'y').manual).toBeDefined();
});

it('keeps incompatible x types independent and honors per-pane all-axis display', () => {
  const base = layoutSpec(branch('vstack', [leaf(0), leaf(1)], true), 2);
  const value: Spec = {
    ...base,
    panes: base.panes.map((pane, i) => ({
      ...pane,
      options: { show_x: 'all' },
      axes: {
        ...pane.axes,
        x: { ...pane.axes.x, type: i === 0 ? 'linear' : 'log' },
      },
    })),
  };
  const { renderer } = rendererFor(value);
  expect(renderer.layerAxis(0, 'x')).not.toBe(renderer.layerAxis(1, 'x'));
  expect(
    renderer.chartAxes().filter(axis => axis.dimension === 'x' && axis.visible)
  ).toHaveLength(2);
  expect(renderer.axes.has(paneAxisKey(value, 'p1', 'x'))).toBe(true);
});

it('aligns shared x plot edges despite different y-axis lanes and preserves local sides', () => {
  const base = layoutSpec(branch('vstack', [leaf(0), leaf(1)], true), 2);
  const value: Spec = {
    ...base,
    panes: base.panes.map((pane, i) => ({
      ...pane,
      axes: {
        ...pane.axes,
        x: { ...pane.axes.x, side: i === 0 ? 'top' : 'bottom' },
        y: { ...pane.axes.y, side: i === 0 ? 'left' : 'right' },
      },
    })),
  };
  const { renderer } = rendererFor(value);
  const first = renderer.viewport(1000, 800, 'p0');
  const second = renderer.viewport(1000, 800, 'p1');
  expect(first.x).toBe(second.x);
  expect(first.width).toBe(second.width);
  expect(
    renderer
      .chartAxes()
      .filter(axis => axis.dimension === 'x')
      .map(axis => axis.side)
  ).toEqual(['top', 'bottom']);
});

it('superimposes unlike trees and resolves the topmost pane without merging identities', () => {
  const value = layoutSpec(
    branch('overlay', [
      branch('vstack', [leaf(0), leaf(1)]),
      branch('hstack', [leaf(2), leaf(3)]),
    ])
  );
  const { renderer } = rendererFor(value);
  const v = renderer.viewport(1000, 800, 'p3');
  expect(
    renderer.paneAt(v.x + v.width / 2, v.y + v.height / 2, 1000, 800)
  ).toBe('p3');
  expect(renderer.axes.size).toBe(8);
  expect(renderer.groups.size).toBe(4);
});

it('occludes lower marks and input inside inset tiles without changing their transforms', () => {
  const base = layoutSpec(branch('overlay', [leaf(0), leaf(1)]), 2);
  const value = {
    ...base,
    panes: base.panes.map((pane, i) =>
      i === 0
        ? pane
        : {
            ...pane,
            options: { rect: [0.5, 0.1, 0.4, 0.4] },
          }
    ),
  };
  const { renderer, backend } = rendererFor(value);
  renderer.draw(800, 600, 2, {
    background: [1, 1, 1, 1],
    grid: 'gray',
    foreground: 'black',
    palette: [[1, 0, 0, 1]],
    lineWidth: 2,
    pointRadius: 3,
    font: '12px sans-serif',
  });
  const axes = renderer.chartAxes(800, 600);
  const backdrop = axes.find(axis => axis.pane === 'p1')?.backdrop;
  expect(backdrop).toBeDefined();
  if (backdrop === undefined) throw new Error('Missing backdrop');
  const [main, inset] = backend.draw.mock.calls[0][2];
  expect(main.clips?.length).toBeGreaterThan(0);
  expect(inset.clips).toBeUndefined();
  for (const clip of main.clips ?? []) {
    const cover = {
      x: backdrop.x * 2,
      y: backdrop.y * 2,
      width: backdrop.width * 2,
      height: backdrop.height * 2,
    };
    expect(uncovered(clip, [cover])).toEqual([clip]);
  }
  expect(
    renderer.paneAt(backdrop.x + 2, backdrop.y + 2, 800, 600)
  ).toBeUndefined();
  expect(
    uncovered({ x: 0, y: 0, width: 10, height: 10 }, [
      { x: 0, y: 0, width: 10, height: 10 },
    ])
  ).toEqual([]);
});

it('supports forty named axes and forty channels without a structural cap', () => {
  const base = spec();
  const layers = Array.from({ length: 40 }, (_, id) => ({
    ...base.layers[0],
    id,
    y_axis: `y${id}`,
    channels: {
      ...base.layers[0].channels,
      ...Object.fromEntries(
        Array.from({ length: 38 }, (__, i) => [
          `hover:${i}`,
          base.layers[0].channels.y,
        ])
      ),
    },
  }));
  const value: Spec = {
    ...base,
    options: { legend: false },
    layers,
    panes: [
      {
        ...base.panes[0],
        layers: layers.map(layer => layer.id),
        axes: {
          x: base.panes[0].axes.x,
          ...Object.fromEntries(
            layers.map(layer => [
              layer.y_axis,
              { ...base.panes[0].axes.y, side: 'right' as const },
            ])
          ),
        },
      },
    ],
  };
  const { renderer } = rendererFor(value);
  const axes = renderer.chartAxes();
  expect(
    axes.filter(axis => axis.side === 'right').map(axis => axis.offset)
  ).toEqual(Array.from({ length: 40 }, (_, i) => i * 64));
  expect(renderer.viewport(4000, 1000).width).toBeGreaterThan(1000);
  expect(renderer.layers.get(0)?.channels).toHaveProperty('hover:37');
});
