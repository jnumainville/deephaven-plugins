/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { PerformanceMonitor } from '../model/PerformanceMonitor';
import { SonarRenderer } from '../render/SonarRenderer';
import { HoverQueries } from '../chart/HoverQueries';
import { spec, keys } from './fixtures';
import type { ColumnData } from '../transport/DeltaSource';

it('resolves full unified hits at 1M rows under 1ms and respects hidden groups', async () => {
  const original = spec();
  const value = {
    ...original,
    layers: [
      {
        ...original.layers[0],
        channels: {
          ...original.layers[0].channels,
          x: { column: 'X', slot: 'F1', type: 'f64' as const, dtype: 'double' },
        },
      },
    ],
  };
  const count = 1000000;
  const arena = new MarkArena(value);
  const index = new KeyIndex();
  index.apply({
    type: 'snapshot',
    rows: keys([
      { id: BigInt(7), label: 'A' },
      { id: BigInt(8), label: 'B' },
    ]),
  });
  arena.apply({
    type: 'snapshot',
    rows: {
      rowKeys: Float64Array.from({ length: count }, (_, i) => i),
      columns: new Map<string, ColumnData>([
        ['Layer', new Int32Array(count)],
        ['Lod', new Int32Array(count)],
        ['RowIdHi', new Int32Array(count)],
        ['RowIdLo', Int32Array.from({ length: count }, (_, i) => i)],
        [
          'GroupId',
          BigInt64Array.from({ length: count }, (_, i) => BigInt(7 + (i % 2))),
        ],
        ['F0', Float64Array.from({ length: count }, (_, i) => i % 2)],
        [
          'F1',
          Float64Array.from({ length: count }, (_, i) => Math.floor(i / 2)),
        ],
      ]),
    },
  });
  const renderer = new SonarRenderer(value, arena, index, {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  });
  renderer.sync();
  const query = new HoverQueries(
    () => renderer,
    () => undefined,
    arena,
    index,
    () => (_axis, raw) => raw.toString(),
    error => {
      throw error;
    },
    () => undefined,
    new PerformanceMonitor()
  );
  try {
    query.x(0.5, 0.5, true, 800, 500);
    await new Promise<void>((resolve, reject) => {
      const deadline = performance.now() + 15000;
      const poll = (): void => {
        if (!query.loading) resolve();
        else if (performance.now() > deadline) {
          reject(new Error('INDEX_BUILD_TIMEOUT'));
        } else setTimeout(poll, 10);
      };
      poll();
    });
    const timings: number[] = [];
    for (let i = 0; i < 1000; i += 1) {
      const started = performance.now();
      const hits = query.x(0.2 + i / 2000, 0.5, true, 800, 500);
      timings.push(performance.now() - started);
      expect(hits).toHaveLength(2);
      expect(hits[0].values.x).not.toBeNull();
    }
    timings.sort((a, b) => a - b);
    process.stdout.write(
      `Sonar full 1M unified hover p95: ${timings[950].toFixed(4)} ms\n`
    );
    expect(timings[950]).toBeLessThan(1);
    renderer.hidden.add('0/0/7');
    expect(query.x(0.5, 0.5, true, 800, 500)).toHaveLength(1);
  } finally {
    query.close();
    renderer.dispose();
  }
}, 30000);
