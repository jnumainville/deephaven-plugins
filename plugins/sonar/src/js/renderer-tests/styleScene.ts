import { createElement } from 'react';
import { createRoot } from 'react-dom/client';
import golden from '../../../test/golden/scatter.json';
import { MarkArena } from '../src/model/MarkArena';
import { KeyIndex } from '../src/model/KeyIndex';
import { SonarRenderer } from '../src/render/SonarRenderer';
import { WebGpuBackend } from '../src/render/WebGpuBackend';
import { getSharedDevice } from '../src/render/sharedDevice';
import type { Spec, Json } from '../src/spec/sonar-spec';
import type { ColumnData, RowBatch } from '../src/transport/DeltaSource';
import type { SonarTheme } from '../src/render/Backend';
import { resolveTheme } from '../src/chart/theme';
import Colorbars from '../src/chart/Colorbars';
import { validateSpec } from '../src/spec/validateSpec';

/** Render deterministic style encodings through the actual production GPU path. */
export async function styleScene(options: Record<string, Json>): Promise<{
  renderer: SonarRenderer;
  errors: string[];
  tick: () => Promise<void>;
  recolor: (styles?: Record<string, string | number | null>) => Promise<void>;
  refreshColors: () => Promise<void>;
  point: (x: number, y: number) => readonly number[];
}> {
  const original = validateSpec(JSON.parse(JSON.stringify(golden.spec)));
  const mark = String(options.mark ?? 'scatter');
  const channels = {
    x: { column: 'X', slot: 'F0', type: 'f64' as const, dtype: 'double' },
    y: { column: 'Y', slot: 'F1', type: 'f64' as const, dtype: 'double' },
    ...(options.numeric === true
      ? {
          color: {
            column: 'Value',
            slot: 'F2',
            type: 'f64' as const,
            dtype: 'double',
          },
          size: {
            column: 'Size',
            slot: 'F3',
            type: 'f64' as const,
            dtype: 'double',
          },
          opacity: {
            column: 'Alpha',
            slot: 'F4',
            type: 'f64' as const,
            dtype: 'double',
          },
        }
      : {}),
  };
  const spec: Spec = {
    ...original,
    layers: [
      {
        ...original.layers[0],
        mark,
        channels,
        options,
        ...(options.groups === true ? { by: ['Sym'] } : {}),
      },
    ],
    panes: [
      {
        ...original.panes[0],
        axes: {
          x: { type: 'linear', side: null, options: { range: [0, 4] } },
          y: { type: 'linear', side: null, options: { range: [0, 4] } },
        },
      },
    ],
  };
  const arena = new MarkArena(spec);
  /** Emit full-schema rows, changing only style values on the tick. */
  const rows = (tick = false): RowBatch => {
    const columns = new Map<string, ColumnData>([
      ['Layer', new Int32Array(3)],
      ['Lod', new Int32Array(3)],
      [
        'GroupId',
        BigInt64Array.from(
          options.groups === true
            ? [BigInt(1), BigInt(2), BigInt(3)]
            : [BigInt(1), BigInt(1), BigInt(1)]
        ),
      ],
      ['RowIdHi', new Int32Array(3)],
      ['RowIdLo', Int32Array.from([1, 2, 3])],
      ['F0', Float64Array.from([1, 2, 3])],
      ['F1', Float64Array.from([2, 2, 2])],
      ['F2', Float64Array.from(tick ? [1, 0.5, 0] : [0, 0.5, 1])],
      ['F3', Float64Array.from([4, 8, 12])],
      ['F4', Float64Array.from([1, 0.5, 1])],
    ]);
    if (options.numeric !== true) {
      ['F2', 'F3', 'F4'].forEach(name => columns.delete(name));
    }
    return { rowKeys: Float64Array.from([0, 1, 2]), columns };
  };
  arena.apply({ type: 'snapshot', rows: rows() });
  const keys = new KeyIndex();
  const host = document.getElementById('chart');
  if (host === null) throw new Error('Missing host');
  host.style.background = 'white';
  const canvas = document.createElement('canvas');
  canvas.width = 800;
  canvas.height = 500;
  host.append(canvas);
  const device = await getSharedDevice(navigator.gpu);
  const context = canvas.getContext('webgpu');
  if (context === null) throw new Error('WEBGPU_UNAVAILABLE');
  const errors: string[] = [];
  device.addEventListener('uncapturederror', event =>
    errors.push(event.error.message)
  );
  const backend = await WebGpuBackend.create(
    device,
    context,
    navigator.gpu.getPreferredCanvasFormat()
  );
  const renderer = new SonarRenderer(spec, arena, keys, backend);
  let theme: SonarTheme = {
    ...resolveTheme(host),
    background: [1, 1, 1, 1],
    palette:
      options.groups === true
        ? [
            [1, 0, 0, 1],
            [0, 0, 1, 1],
            [0, 128 / 255, 0, 1],
          ]
        : [[1, 0, 0, 1]],
    pointRadius: 12,
  };
  /** Complete queued work before taking pixel measurements. */
  const draw = async (): Promise<void> => {
    renderer.sync();
    renderer.draw(800, 500, 1, theme);
    await backend.completed();
  };
  await draw();
  const chrome = document.createElement('div');
  host.append(chrome);
  createRoot(chrome).render(
    createElement(Colorbars, {
      bars: renderer.colorbars(),
      className: 'custom-colorbar',
    })
  );
  return {
    renderer,
    errors,
    /** Re-resolve inherited CSS while preserving identical numeric theme fields. */
    refreshColors: async (): Promise<void> => {
      theme = { ...theme, resolveColor: resolveTheme(host).resolveColor };
      await draw();
    },
    /** Change numeric colors without changing geometry or rebuilding the figure. */
    tick: async (): Promise<void> => {
      const empty = rows();
      arena.apply({
        type: 'delta',
        removed: new Float64Array(),
        added: {
          rowKeys: new Float64Array(),
          columns: new Map(
            [...empty.columns].map(([name, data]) => [name, data.slice(0, 0)])
          ),
        },
        modified: rows(true),
      });
      await draw();
    },
    /** Change only the dictionary, exercising rule/map override uniforms. */
    recolor: async (styles = { color: 'green' }): Promise<void> => {
      keys.apply({
        type: 'snapshot',
        rows: {
          rowKeys: Float64Array.from([0]),
          columns: new Map<string, ColumnData>([
            ['Kind', Int32Array.from([0])],
            ['Layer', Int32Array.from([0])],
            ['Axis', ['']],
            ['Id', BigInt64Array.from([BigInt(1)])],
            ['Key', ['group']],
            ['Label', ['A']],
            ['Order', BigInt64Array.from([BigInt(0)])],
            ...Object.entries(styles).map(
              ([name, value]): [string, ColumnData] => [
                `Style_${name}`,
                ['size', 'opacity', 'line_width'].includes(name)
                  ? Float64Array.from([typeof value === 'number' ? value : NaN])
                  : [typeof value === 'string' ? value : null],
              ]
            ),
          ]),
        },
      });
      await draw();
    },
    /** Locate a data position in physical output pixels for exact assertions. */
    point: (x, y): readonly number[] => {
      const viewport = renderer.viewport(800, 500);
      return [
        viewport.x + (x / 4) * viewport.width,
        viewport.y + (1 - y / 4) * viewport.height,
      ];
    },
  };
}
