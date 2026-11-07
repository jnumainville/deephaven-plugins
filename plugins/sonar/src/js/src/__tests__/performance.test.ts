/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { reconcileRowKeys } from '../transport/jsapi/reconcileRowKeys';
import { type ColumnData, type RowBatch } from '../transport/DeltaSource';
import { spec } from './fixtures';

/** Generate column-major batches without timing fixture object allocation. */
function rows(start: number, count: number): RowBatch {
  return {
    rowKeys: Float64Array.from({ length: count }, (_, i) => start + i),
    columns: new Map<string, ColumnData>([
      ['Layer', new Int32Array(count)],
      ['Lod', new Int32Array(count)],
      ['RowIdHi', new Int32Array(count)],
      ['RowIdLo', Int32Array.from({ length: count }, (_, i) => start + i)],
      [
        'GroupId',
        BigInt64Array.from({ length: count }, (_, i) =>
          BigInt((start + i) % 20)
        ),
      ],
      ['I0Hi', new Int32Array(count)],
      ['I0Lo', Int32Array.from({ length: count }, (_, i) => start + i)],
      [
        'F0',
        Float64Array.from({ length: count }, (_, i) =>
          Math.sin((start + i) / 100)
        ),
      ],
    ]),
  };
}

it('measures initial load and rolling topology independently of fixture construction and GPU work', () => {
  const count = Number(process.env.SONAR_CPU_ROWS ?? 100000);
  const initial = rows(0, count);
  const added = rows(count, 1000);
  const empty = rows(0, 0);
  const arena = new MarkArena(spec());
  const started = performance.now();
  arena.apply({ type: 'snapshot', rows: initial });
  arena.takeChanges();
  for (const id of arena.groupIds()) {
    arena.groupSlots(0, BigInt(id.split('/')[2]));
  }
  const firstMs = performance.now() - started;
  const current = Float64Array.from({ length: count }, (_, i) => i + 1000);
  const removed = initial.rowKeys.slice(0, 1000);
  const reconcileStart = performance.now();
  const shifted = reconcileRowKeys(
    initial.rowKeys,
    current,
    added.rowKeys,
    removed
  );
  const reconcileMs = performance.now() - reconcileStart;
  const tickStart = performance.now();
  arena.apply({ type: 'delta', added, modified: empty, removed, shifted });
  arena.takeChanges();
  for (const id of arena.groupIds()) {
    arena.groupSlots(0, BigInt(id.split('/')[2]));
  }
  const rollingMs = performance.now() - tickStart;
  expect(arena.size).toBe(count);
  expect(arena.getSlot(0, BigInt(count))).toBeDefined();
  process.stdout.write(
    `SONAR_CPU_MEASUREMENT ${JSON.stringify({
      rows: count,
      firstMs,
      reconcileMs,
      rollingMs,
    })}\n`
  );
});
