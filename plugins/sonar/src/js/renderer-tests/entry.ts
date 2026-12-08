import golden from '../../../test/golden/line.json';
import { MarkArena } from '../src/model/MarkArena';
import { KeyIndex } from '../src/model/KeyIndex';
import type { Spec, Json } from '../src/spec/sonar-spec';
import { validateSpec } from '../src/spec/validateSpec';
import { SonarRenderer } from '../src/render/SonarRenderer';
import { WebGpuBackend } from '../src/render/WebGpuBackend';
import { getSharedDevice } from '../src/render/sharedDevice';
import { ChartController } from '../src/chart/ChartController';
import type { ChartChrome } from '../src/chart/Axes';
import type { ModelState } from '../src/model/SonarModel';
import type { ViewAction } from '../src/model/ViewMessages';
import type { RowBatch, ColumnData } from '../src/transport/DeltaSource';
import type { SonarTheme } from '../src/render/Backend';
import { splitInteger } from '../src/render/values';
import { CalendarScale } from '../src/render/CalendarScale';
import { joinInt64 } from '../src/model/int64';
import chartStyles from '../src/chart/SonarChart.css?inline';
import { PerformanceMonitor } from '../src/model/PerformanceMonitor';

export { getSharedDevice };
export { resolveTheme } from '../src/chart/theme';

/** Source parameters for deterministic geometry and precision regression fixtures. */
export interface SceneOptions {
  spec?: Spec;
  rows?: number;
  groups?: number;
  point?: boolean;
  origin?: string;
  integerStep?: string;
  doubleOrigin?: number;
  log?: boolean;
  nullMiddle?: boolean;
  rolling?: boolean;
  profiling?: boolean;
  styled?: boolean;
  chart?: Record<string, Json>;
  textLabels?: readonly string[];
  calendarSessions?: readonly (readonly [string, string, string])[];
  /** Give group key rows distinct `by` display values (`G0`, `G1`, ...). */
  byValues?: boolean;
}

/** Supply the same immutable inverse-session rows as the core producer. */
function calendarRows(options: SceneOptions) {
  return (options.calendarSessions ?? []).map((session, index) => ({
    kind: 2,
    layer: 0,
    axis: 'x',
    id: BigInt(1000 + index),
    key: `calendar:${session[0]}`,
    label: JSON.stringify(session),
    order: BigInt(session[0]),
    by: [],
    styles: {},
  }));
}

/** Build production-shaped rows without depending on Jest or a running engine. */
function batch(
  spec: Spec,
  options: SceneOptions,
  start: number,
  count: number,
  tick = 0
): RowBatch {
  const total = options.rows ?? 300;
  const groups = options.groups ?? 2;
  const perGroup = Math.ceil(total / groups);
  const x = new Float64Array(count);
  const high = new Int32Array(count);
  const low = new Int32Array(count);
  const y = new Float64Array(count);
  const group = new BigInt64Array(count);
  for (let i = 0; i < count; i += 1) {
    const index = start + i;
    const position =
      options.rolling === true ? Math.floor(index / groups) : index % perGroup;
    const groupIndex =
      options.rolling === true ? index % groups : Math.floor(index / perGroup);
    const words = splitInteger(
      BigInt(options.origin ?? 0) +
        BigInt(position) * BigInt(options.integerStep ?? 1)
    );
    [high[i], low[i]] = words;
    x[i] = (options.doubleOrigin ?? 0) + position * 0.125;
    y[i] =
      options.log === true
        ? 10 ** ((position / Math.max(1, perGroup - 1)) * 2)
        : Math.sin(position * 0.035 + tick) + groupIndex * 3;
    if (options.nullMiddle === true && position === Math.floor(perGroup / 2)) {
      y[i] = NaN;
    }
    group[i] = BigInt(groupIndex + 1);
  }
  const columns = new Map<string, ColumnData>([
    [
      'Layer',
      Int32Array.from(
        { length: count },
        (_, i) => spec.layers[(start + i) % spec.layers.length].id
      ),
    ],
    ['Lod', new Int32Array(count)],
    ['GroupId', group],
    ['RowIdHi', new Int32Array(count)],
    ['RowIdLo', Int32Array.from({ length: count }, (_, i) => start + i)],
    ['F0', y],
  ]);
  const channels = spec.layers.flatMap(layer => Object.values(layer.channels));
  if (channels.some(channel => channel.slot === 'F1')) columns.set('F1', x);
  if (channels.some(channel => channel.slot === 'F2')) {
    columns.set(
      'F2',
      Float64Array.from(y, value => value - 0.25)
    );
  }
  if (channels.some(channel => channel.slot === 'F3')) {
    columns.set(
      'F3',
      Float64Array.from(x, value => value + 0.5)
    );
  }
  if (options.textLabels !== undefined) {
    columns.set(
      'C0',
      BigInt64Array.from({ length: count }, (_, i) =>
        BigInt(101 + ((start + i) % (options.textLabels?.length ?? 1)))
      )
    );
  }
  if (channels.some(channel => channel.slot === 'I0')) {
    columns.set('I0Hi', high);
    columns.set('I0Lo', low);
  }
  for (const layer of spec.layers) {
    for (const [name, channel] of Object.entries(layer.channels)) {
      if (name.startsWith('lod:')) {
        if (channel.type === 'i64') {
          columns.set(`${channel.slot}Hi`, new Int32Array(count));
          columns.set(`${channel.slot}Lo`, new Int32Array(count));
        } else {
          columns.set(channel.slot, new Float64Array(count).fill(NaN));
        }
      }
    }
  }
  if (options.calendarSessions !== undefined) {
    const calendar = new CalendarScale(calendarRows(options));
    for (const layer of spec.layers) {
      for (const [name, raw] of Object.entries(layer.channels).filter(([key]) =>
        key.startsWith('wall:')
      )) {
        const projected = layer.channels[name.slice(5)];
        const hi = columns.get(`${projected.slot}Hi`);
        const lo = columns.get(`${projected.slot}Lo`);
        if (hi === undefined || lo === undefined) {
          throw new Error('Missing fixture calendar coordinate');
        }
        const words = Array.from({ length: count }, (_, i) =>
          splitInteger(calendar.toWall(joinInt64(Number(hi[i]), Number(lo[i]))))
        );
        columns.set(
          `${raw.slot}Hi`,
          Int32Array.from(words, value => value[0])
        );
        columns.set(
          `${raw.slot}Lo`,
          Int32Array.from(words, value => value[1])
        );
      }
    }
  }
  return {
    rowKeys: Float64Array.from({ length: count }, (_, i) => start + i),
    columns,
  };
}

/** Provide the same observable model surface used by the real chart controller. */
export class SceneModel {
  readonly performance = new PerformanceMonitor();

  readonly arena: MarkArena;

  readonly keys = new KeyIndex();

  readonly spec: Spec;

  private readonly listeners = new Set<(state: ModelState) => void>();

  private nextRow: number;

  /** Seed grouped data and its dictionary using the Python golden contract. */
  constructor(readonly options: SceneOptions) {
    this.performance.enabled = options.profiling === true;
    this.nextRow = options.rows ?? 300;
    const value = validateSpec(JSON.parse(JSON.stringify(golden.spec)));
    this.spec = {
      ...value,
      options: { ...value.options, legend: false, ...options.chart },
      layers: [
        {
          ...value.layers[0],
          mark: options.point === true ? 'scatter' : 'line',
          options: {
            ...value.layers[0].options,
            ...options.chart,
            style_keys: options.styled === true,
          },
          channels: {
            ...value.layers[0].channels,
            x:
              options.doubleOrigin !== undefined
                ? { column: 'X', slot: 'F1', type: 'f64', dtype: 'double' }
                : {
                    ...value.layers[0].channels.x,
                    dtype:
                      options.origin === undefined
                        ? 'long'
                        : 'java.time.Instant',
                  },
          },
        },
      ],
      panes: [
        {
          ...value.panes[0],
          axes: {
            x: {
              type: options.origin === undefined ? 'linear' : 'time',
              side: null,
              options: {},
            },
            y: {
              type: options.log === true ? 'log' : 'linear',
              side: null,
              options: {},
            },
          },
        },
      ],
    };
    if (options.spec !== undefined) this.spec = validateSpec(options.spec);
    this.arena = new MarkArena(this.spec);
    this.arena.apply({
      type: 'snapshot',
      rows: batch(this.spec, options, 0, options.rows ?? 300),
    });
    const groups = options.groups ?? 2;
    this.keys.apply({
      type: 'snapshot',
      rows: {
        rowKeys: Float64Array.from({ length: groups }, (_, i) => i),
        columns: new Map<string, ColumnData>([
          ['Kind', new Int32Array(groups)],
          ['Layer', new Int32Array(groups)],
          ['Axis', Array.from({ length: groups }, () => '')],
          [
            'Id',
            BigInt64Array.from({ length: groups }, (_, i) => BigInt(i + 1)),
          ],
          ['Key', Array.from({ length: groups }, (_, i) => `group:${i}`)],
          ['Label', Array.from({ length: groups }, (_, i) => `Group ${i}`)],
          [
            'Order',
            BigInt64Array.from({ length: groups }, (_, i) => BigInt(i)),
          ],
          ...(options.byValues === true
            ? [
                [
                  'B0',
                  Array.from({ length: groups }, (_, i) => `G${i}`),
                ] as const,
              ]
            : []),
        ]),
      },
    });
    if (options.calendarSessions !== undefined) {
      const entries = this.spec.layers.flatMap(layer => {
        const pane = this.spec.panes.find(candidate =>
          candidate.layers.includes(layer.id)
        );
        if (pane === undefined) throw new Error('Missing fixture pane');
        return Object.entries(pane.axes)
          .filter(([, axis]) => axis.options.calendar != null)
          .flatMap(([axis]) =>
            calendarRows(options).map(entry => ({
              ...entry,
              layer: layer.id,
              axis,
            }))
          );
      });
      this.keys.apply({
        type: 'delta',
        added: {
          rowKeys: Float64Array.from(entries, (_, i) => groups + i),
          columns: new Map<string, ColumnData>([
            ['Kind', Int32Array.from(entries, entry => entry.kind)],
            ['Layer', Int32Array.from(entries, entry => entry.layer)],
            ['Axis', entries.map(entry => entry.axis)],
            ['Id', BigInt64Array.from(entries, entry => entry.id)],
            ['Key', entries.map(entry => entry.key)],
            ['Label', entries.map(entry => entry.label)],
            ['Order', BigInt64Array.from(entries, entry => entry.order)],
          ]),
        },
        modified: { rowKeys: new Float64Array(), columns: new Map() },
        removed: new Float64Array(),
      });
    }
    if (options.textLabels !== undefined) {
      const count = options.textLabels.length;
      this.keys.apply({
        type: 'delta',
        added: {
          rowKeys: Float64Array.from({ length: count }, (_, i) => groups + i),
          columns: new Map<string, ColumnData>([
            ['Kind', Int32Array.from({ length: count }, () => 1)],
            ['Layer', new Int32Array(count)],
            ['Axis', Array.from({ length: count }, () => '@text')],
            [
              'Id',
              BigInt64Array.from({ length: count }, (_, i) => BigInt(101 + i)),
            ],
            ['Key', options.textLabels.map(label => `text:${label}`)],
            ['Label', [...options.textLabels]],
            [
              'Order',
              BigInt64Array.from({ length: count }, (_, i) => BigInt(i)),
            ],
          ]),
        },
        modified: { rowKeys: new Float64Array(), columns: new Map() },
        removed: new Float64Array(),
      });
    }
  }

  /** Whether view changes are reported, as for a figure displayed through `sn.view`. */
  controlled = false;

  /** VIEW_CHANGE payloads the chart reported, newest last. */
  readonly viewChanges: unknown[] = [];

  private viewListener?: (action: ViewAction) => void;

  /** Accept the chart's view-action listener, as the production model does. */
  onViewAction(listener: (action: ViewAction) => void): () => void {
    this.viewListener = listener;
    return () => {
      this.viewListener = undefined;
    };
  }

  /** Deliver one Python view-controller action to the mounted chart. */
  viewAction(action: ViewAction): void {
    this.viewListener?.(action);
  }

  /** Record a settled view report instead of sending it to a server. */
  sendViewChange(change: unknown): void {
    if (this.controlled) this.viewChanges.push(change);
  }

  /** Retain callbacks exactly as the production model does. */
  subscribe(listener: (state: ModelState) => void): () => void {
    this.listeners.add(listener);
    listener({ status: 'ready', rows: this.arena.size, keys: this.keys.size });
    return () => this.listeners.delete(listener);
  }

  /** Deliver a completed replacement snapshot through the controller's observable model. */
  replace(rows: RowBatch): void {
    this.arena.apply({ type: 'snapshot', rows });
    this.notify();
  }

  /** Modify payloads without changing semantic slots or line topology. */
  tick(count: number, phase = 1): void {
    this.arena.apply({
      type: 'delta',
      added: batch(this.spec, this.options, 0, 0),
      modified: batch(this.spec, this.options, 0, count, phase),
      removed: new Float64Array(),
    });
    this.notify();
  }

  /** Append marks into unused capacity without removing any selected identities. */
  append(count: number): void {
    this.arena.apply({
      type: 'delta',
      added: batch(this.spec, this.options, this.nextRow, count),
      modified: batch(this.spec, this.options, 0, 0),
      removed: new Float64Array(),
    });
    this.nextRow += count;
    this.notify();
  }

  /** Append grouped rows while removing the oldest window, preserving surviving slots. */
  roll(count: number): void {
    this.arena.apply({
      type: 'delta',
      added: batch(this.spec, this.options, this.nextRow, count),
      modified: batch(this.spec, this.options, 0, 0),
      removed: Float64Array.from(
        { length: count },
        (_, i) => this.nextRow - (this.options.rows ?? 300) + i
      ),
    });
    this.nextRow += count;
    this.notify();
  }

  /** Modify live group styles and notify the production controller without replacing it. */
  style(color: string): void {
    const count = this.options.groups ?? 2;
    this.keys.apply({
      type: 'delta',
      added: { rowKeys: new Float64Array(), columns: new Map() },
      modified: {
        rowKeys: Float64Array.from({ length: count }, (_, i) => i),
        columns: new Map<string, ColumnData>([
          ['Kind', new Int32Array(count)],
          ['Layer', new Int32Array(count)],
          ['Axis', Array.from({ length: count }, () => '')],
          [
            'Id',
            BigInt64Array.from({ length: count }, (_, i) => BigInt(i + 1)),
          ],
          ['Key', Array.from({ length: count }, (_, i) => `group:${i}`)],
          ['Label', Array.from({ length: count }, (_, i) => `Group ${i}`)],
          ['Order', BigInt64Array.from({ length: count }, (_, i) => BigInt(i))],
          ['Style_color', Array.from({ length: count }, () => color)],
        ]),
      },
      removed: new Float64Array(),
    });
    this.notify();
  }

  /** Publish the same ready-state notification after either synthetic delta shape. */
  private notify(): void {
    for (const listener of this.listeners) {
      listener({
        status: 'ready',
        rows: this.arena.size,
        keys: this.keys.size,
      });
    }
  }
}

export const theme: SonarTheme = {
  background: [1, 1, 1, 1],
  foreground: 'black',
  grid: '#dddddd',
  palette: [
    [1, 0, 0, 1],
    [0, 0, 1, 1],
  ],
  lineWidth: 2,
  pointRadius: 3,
  font: '12px sans-serif',
};

/** Create a real GPU-backed scene for pixel and frame-cost tests. */
export async function scene(options: SceneOptions = {}): Promise<{
  device: GPUDevice;
  model: SceneModel;
  renderer: SonarRenderer;
  backend: WebGpuBackend;
  canvas: HTMLCanvasElement;
  errors: string[];
}> {
  const host = document.getElementById('chart');
  if (host === null) throw new Error('Missing test host');
  const canvas = document.createElement('canvas');
  canvas.width = 800;
  canvas.height = 500;
  host.append(canvas);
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
  const model = new SceneModel(options);
  const renderer = new SonarRenderer(
    model.spec,
    model.arena,
    model.keys,
    backend
  );
  renderer.sync();
  renderer.draw(800, 500, 1, theme);
  await device.queue.onSubmittedWorkDone();
  return { device, model, renderer, backend, canvas, errors };
}

/** Build fresh GPU buffers as a visual reference for incrementally maintained geometry. */
export async function reference(
  current: Awaited<ReturnType<typeof scene>>
): Promise<{
  canvas: HTMLCanvasElement;
  renderer: SonarRenderer;
}> {
  const canvas = document.createElement('canvas');
  canvas.width = 800;
  canvas.height = 500;
  document.body.append(canvas);
  const context = canvas.getContext('webgpu');
  if (context === null) throw new Error('WEBGPU_UNAVAILABLE');
  const backend = await WebGpuBackend.create(
    current.device,
    context,
    navigator.gpu.getPreferredCanvasFormat()
  );
  const renderer = new SonarRenderer(
    current.model.spec,
    current.model.arena,
    current.model.keys,
    backend
  );
  renderer.sync();
  renderer.draw(800, 500, 1, theme);
  await current.device.queue.onSubmittedWorkDone();
  return { canvas, renderer };
}

/** Exercise real browser input/theme/device lifecycle without a Deephaven server. */
export function controlled(options: SceneOptions = {}): {
  host: HTMLDivElement;
  canvas: HTMLCanvasElement;
  model: SceneModel;
  controller: ChartController;
  state: { chrome?: ChartChrome; error?: string; frames: number };
} {
  const host = document.getElementById('chart');
  if (!(host instanceof HTMLDivElement)) throw new Error('Missing test host');
  host.className = 'sonar-chart';
  const style = document.createElement('style');
  style.textContent = chartStyles;
  document.head.append(style);
  const canvas = document.createElement('canvas');
  host.append(canvas);
  const model = new SceneModel(options);
  const state: { chrome?: ChartChrome; error?: string; frames: number } = {
    frames: 0,
  };
  const controller = new ChartController(
    host,
    canvas,
    model,
    (_axis, value) => value.toString(),
    chrome => {
      state.chrome = chrome;
      state.frames += 1;
      host.dataset.ready = 'true';
    },
    error => {
      state.error = error.message;
      host.dataset.error = error.message;
    },
    error => {
      state.error = error?.message;
      if (error === undefined) delete host.dataset.error;
      else host.dataset.error = error.message;
    }
  );
  return { host, canvas, model, controller, state };
}
