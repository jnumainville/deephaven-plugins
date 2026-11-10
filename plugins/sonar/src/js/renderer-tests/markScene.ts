import { createElement } from 'react';
import { createRoot } from 'react-dom/client';
import golden from '../../../test/golden/line.json';
import { MarkArena } from '../src/model/MarkArena';
import { KeyIndex } from '../src/model/KeyIndex';
import { SonarRenderer } from '../src/render/SonarRenderer';
import { WebGpuBackend } from '../src/render/WebGpuBackend';
import { getSharedDevice } from '../src/render/sharedDevice';
import type { Channel, Spec, Json } from '../src/spec/sonar-spec';
import type { ColumnData, RowBatch } from '../src/transport/DeltaSource';
import type { SonarTheme } from '../src/render/Backend';
import { validateSpec } from '../src/spec/validateSpec';
import Axes, { Grid } from '../src/chart/Axes';
import styles from '../src/chart/SonarChart.css?inline';

/** Create deterministic marks with production transport and real GPU execution. */
export async function markScene(
  mark: string,
  shape = 'linear',
  horizontal = false,
  logY = false,
  chrome = false,
  options: Record<string, Json> = {}
): Promise<{
  canvas: HTMLCanvasElement;
  errors: string[];
  renderer: SonarRenderer;
  tick: () => Promise<void>;
}> {
  const original = validateSpec(JSON.parse(JSON.stringify(golden.spec)));
  /** Declare a numeric fixture channel in the same slot form as engine exports. */
  const channel = (name: string, slot: string): Channel => ({
    column: name,
    slot,
    type: 'f64',
    dtype: 'double',
  });
  const channels: Record<string, Channel> = {
    x: channel('X', 'F1'),
    y: channel('Y', 'F0'),
  };
  if (mark === 'bar' && horizontal) {
    channels.y = {
      column: 'Category',
      slot: 'C0',
      type: 'cat',
      dtype: 'java.lang.String',
    };
  }
  if (['bar', 'area', 'histogram', 'rect'].includes(mark)) {
    channels[horizontal ? 'x2' : 'y2'] = channel('Base', 'F2');
  }
  if (mark === 'histogram' || mark === 'rect') {
    channels.x2 = channel('End', 'F3');
  }
  if (mark === 'ohlc' || mark === 'candlestick') {
    delete channels.y;
    channels.high = channel('High', 'F0');
    channels.low = channel('Low', 'F2');
    channels.open = channel('Open', 'F3');
    channels.close = channel('Close', 'F4');
  }
  if (mark === 'heatmap') channels.color = channel('Color', 'F5');
  if (mark === 'rule') delete channels[horizontal ? 'x' : 'y'];
  let yAxis: Spec['panes'][number]['axes'][string] = {
    type: 'linear',
    side: null,
    options: { range: [0, 6] },
  };
  if (horizontal && mark === 'bar') {
    yAxis = { type: 'category', side: null, options: { range: [-0.5, 2.5] } };
  }
  if (logY) {
    yAxis = { type: 'log', side: null, options: { range: [0.1, 10] } };
  }
  const spec: Spec = {
    ...original,
    layers: [
      {
        ...original.layers[0],
        mark,
        channels,
        options: { line_shape: shape, ...options },
      },
    ],
    panes: [
      {
        ...original.panes[0],
        axes: {
          x: { type: 'linear', side: null, options: { range: [0, 4] } },
          y: yAxis,
        },
      },
    ],
  };
  const arena = new MarkArena(spec);
  /** Build a complete transport batch, including every optional mark slot. */
  const batch = (tick = 0): RowBatch => {
    const columns = new Map<string, ColumnData>([
      ['Layer', new Int32Array(3)],
      ['Lod', new Int32Array(3)],
      ['GroupId', BigInt64Array.from([BigInt(1), BigInt(1), BigInt(1)])],
      ['RowIdHi', new Int32Array(3)],
      ['RowIdLo', Int32Array.from([1, 2, 3])],
      [
        'F0',
        Float64Array.from(
          mark === 'ohlc' || mark === 'candlestick'
            ? [4, 5, 4]
            : [1 + tick, 3 + tick, 2 + tick]
        ),
      ],
      [
        'F1',
        Float64Array.from(
          [1, 2, 3].map(value => value + (horizontal ? tick : 0))
        ),
      ],
      [
        'F2',
        Float64Array.from(
          mark === 'ohlc' || mark === 'candlestick' ? [0, 1, 0] : [0, 0, 0]
        ),
      ],
      [
        'F3',
        Float64Array.from(
          mark === 'ohlc' || mark === 'candlestick'
            ? [1, 2, 3]
            : [1.7, 2.7, 3.7]
        ),
      ],
      ['F4', Float64Array.from([3 + tick, 4 + tick, 1 + tick])],
      ['F5', Float64Array.from([0 + tick, 1, 2])],
    ]);
    if (horizontal && mark === 'bar') {
      columns.set('C0', BigInt64Array.from([BigInt(1), BigInt(2), BigInt(3)]));
    }
    return { rowKeys: Float64Array.from([0, 1, 2]), columns };
  };
  arena.apply({ type: 'snapshot', rows: batch() });
  const keys = new KeyIndex();
  if (horizontal && mark === 'bar') {
    keys.apply({
      type: 'snapshot',
      rows: {
        rowKeys: Float64Array.from([0, 1, 2]),
        columns: new Map<string, ColumnData>([
          ['Kind', Int32Array.from([1, 1, 1])],
          ['Layer', new Int32Array(3)],
          ['Axis', ['y', 'y', 'y']],
          ['Id', BigInt64Array.from([BigInt(1), BigInt(2), BigInt(3)])],
          ['Key', ['cat:1', 'cat:2', 'cat:3']],
          ['Label', ['A', 'B', 'C']],
          ['Order', BigInt64Array.from([BigInt(0), BigInt(1), BigInt(2)])],
        ]),
      },
    });
  }
  const canvas = document.createElement('canvas');
  canvas.width = 800;
  canvas.height = 500;
  document.getElementById('chart')?.append(canvas);
  const device = await getSharedDevice(navigator.gpu);
  const errors: string[] = [];
  device.addEventListener('uncapturederror', event =>
    errors.push(event.error.message)
  );
  const context = canvas.getContext('webgpu');
  if (context === null) throw new Error('WEBGPU_UNAVAILABLE');
  const backend = await WebGpuBackend.create(
    device,
    context,
    navigator.gpu.getPreferredCanvasFormat()
  );
  const renderer = new SonarRenderer(spec, arena, keys, backend);
  const theme: SonarTheme = {
    background: chrome ? [0, 0, 0, 0] : [1, 1, 1, 1],
    foreground: 'black',
    grid: 'gray',
    palette: [[1, 0, 0, 1]],
    lineWidth: 2,
    pointRadius: 3,
    font: '12px sans-serif',
  };
  /** Complete GPU work before a test reads the composited canvas. */
  const draw = async (): Promise<void> => {
    renderer.sync();
    renderer.draw(800, 500, 1, theme);
    await backend.completed();
  };
  await draw();
  if (chrome) {
    const host = canvas.parentElement;
    if (host === null) throw new Error('Missing chart host');
    host.className = 'sonar-chart';
    host.style.background = 'white';
    const style = document.createElement('style');
    style.textContent = styles;
    host.prepend(style);
    const gridHost = document.createElement('div');
    const axesHost = document.createElement('div');
    host.insertBefore(gridHost, canvas);
    host.append(axesHost);
    const axisChrome = {
      width: 800,
      height: 500,
      viewport: renderer.viewport(800, 500),
      theme: { ...theme, grid: 'blue' },
      axes: renderer.chartAxes().map(axis => ({
        ...axis,
        ticks: [
          { position: axis.dimension === 'x' ? 0.25 : 0.5, label: 'test' },
        ],
      })),
    };
    createRoot(gridHost).render(createElement(Grid, axisChrome));
    createRoot(axesHost).render(createElement(Axes, axisChrome));
  }
  return {
    canvas,
    errors,
    renderer,
    /** Modify coordinates using the same delta path as live widgets. */
    tick: async (): Promise<void> => {
      const empty = batch();
      arena.apply({
        type: 'delta',
        removed: new Float64Array(),
        added: {
          rowKeys: new Float64Array(),
          columns: new Map(
            [...empty.columns].map(([name, data]) => [name, data.slice(0, 0)])
          ),
        },
        modified: batch(1),
      });
      await draw();
    },
  };
}
