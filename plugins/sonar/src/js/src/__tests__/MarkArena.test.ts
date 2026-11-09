/** @jest-environment node */
import { performance } from 'perf_hooks';
import { MarkArena } from '../model/MarkArena';
import { delta, marks, spec } from './fixtures';

it('applies add/modify/remove, migrates group membership, and recycles tombstones', () => {
  const arena = new MarkArena(spec());
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id: BigInt(1) }, { id: BigInt(2) }]),
  });
  expect(arena.size).toBe(2);
  expect(arena.getSlot(0, BigInt(1))).toBe(0);
  arena.takeChanges();
  arena.apply(
    delta(
      marks([]),
      marks([{ id: BigInt(2), key: 1, group: BigInt(8), y: 4 }]),
      [0]
    )
  );
  expect(arena.size).toBe(1);
  expect(arena.groupSlots(0, BigInt(7))).toEqual([]);
  expect(arena.groupSlots(0, BigInt(8))).toEqual([1]);
  expect(arena.active[0]).toBe(0);
  expect(arena.takeChanges().columns.get('F0')).toEqual([{ start: 1, end: 2 }]);
  arena.apply(delta(marks([{ id: BigInt(3), key: 9 }])));
  expect(arena.getSlot(0, BigInt(3))).toBe(0);
  expect(arena.active[0]).toBe(1);
});

it('preserves slots and selection handles across sorted-source re-keying', () => {
  const arena = new MarkArena(spec());
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id: BigInt(10) }, { id: BigInt(20) }]),
  });
  const selectedSlot = arena.getSlot(0, BigInt(20));
  arena.takeChanges();
  arena.apply(
    delta(
      marks([
        { id: BigInt(20), key: 10 },
        { id: BigInt(10), key: 11 },
      ]),
      marks([]),
      [0, 1]
    )
  );
  expect(arena.getSlot(0, BigInt(20))).toBe(selectedSlot);
  expect(arena.groupSlots(0, BigInt(7))).toEqual([1, 0]);
  const changes = arena.takeChanges();
  expect(changes.columns.size).toBe(0);
  expect(changes.resized).toBe(false);
  expect(changes.groups.size).toBe(1);
});

it('diffs replacement snapshots and uploads only new or actually changed cells', () => {
  const arena = new MarkArena(spec());
  arena.apply({
    type: 'snapshot',
    rows: marks([
      { id: BigInt(1) },
      { id: BigInt(2), y: NaN },
      { id: BigInt(3) },
    ]),
  });
  arena.takeChanges();
  arena.apply({
    type: 'snapshot',
    rows: marks([
      { id: BigInt(2), key: 50, y: NaN },
      { id: BigInt(3), key: 51, y: 7 },
    ]),
  });
  expect(arena.size).toBe(2);
  expect(arena.getSlot(0, BigInt(2))).toBe(1);
  const changes = arena.takeChanges();
  expect([...changes.columns.keys()]).toEqual(['F0']);
  expect(changes.columns.get('F0')).toEqual([{ start: 2, end: 3 }]);
  expect(changes.active).toEqual([{ start: 0, end: 1 }]);
  expect(changes.resized).toBe(false);
  arena.apply({
    type: 'snapshot',
    rows: marks([
      { id: BigInt(2), key: 50, y: NaN },
      { id: BigInt(3), key: 51, y: 7 },
    ]),
  });
  expect(arena.takeChanges()).toEqual({
    resized: false,
    columns: new Map(),
    active: [],
    groups: new Set(),
  });
});

it('isolates identical row ids across layers and LODs and preserves extreme int64 bits', () => {
  const value = spec();
  const arena = new MarkArena({
    ...value,
    layers: [...value.layers, { ...value.layers[0], id: 1 }],
    levels: [0, 1],
  });
  const id = BigInt('-9223372036854775807');
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id }, { id, layer: 1 }, { id, lod: 1 }]),
  });
  expect(
    new Set([
      arena.getSlot(0, id),
      arena.getSlot(1, id),
      arena.getSlot(0, id, 1),
    ]).size
  ).toBe(3);
  expect(arena.size).toBe(3);
});

it('rejects duplicate identities and malformed batches before changing data', () => {
  const arena = new MarkArena(spec());
  expect(() =>
    arena.apply({
      type: 'snapshot',
      rows: marks([{ id: BigInt(1) }, { id: BigInt(1) }]),
    })
  ).toThrow('DUPLICATE_MARK_IDENTITY');
  const invalid = marks([{ id: BigInt(1) }]);
  const columns = new Map(invalid.columns);
  columns.set('F0', Int32Array.of(1));
  expect(() =>
    arena.apply({ type: 'snapshot', rows: { ...invalid, columns } })
  ).toThrow('INVALID_TABLE_SCHEMA');
  expect(arena.size).toBe(0);
  expect(arena.revision).toBe(0);
  expect([...arena.groupIds()]).toEqual([]);
  expect(arena.takeChanges()).toEqual({
    resized: false,
    columns: new Map(),
    active: [],
    groups: new Set(),
  });
  expect(() =>
    arena.apply({
      type: 'snapshot',
      rows: marks([{ id: BigInt('-9223372036854775808') }]),
    })
  ).toThrow('INVALID_MARK_IDENTITY');
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id: BigInt(1), key: 2 ** 40 }]),
  });
  expect(arena.revision).toBe(1);
  expect(arena.getSlot(0, BigInt(1))).toBe(0);
  expect(arena.groupSlots(0, BigInt(7))).toEqual([0]);
});

it('applies a complete 10k-row modification batch in less than 50 ms', () => {
  const arena = new MarkArena(spec());
  const initial = marks(
    Array.from({ length: 10000 }, (_, i) => ({ id: BigInt(i), y: 0 }))
  );
  const changed = marks(
    Array.from({ length: 10000 }, (_, i) => ({ id: BigInt(i), y: 1 }))
  );
  arena.apply({ type: 'snapshot', rows: initial });
  // Warm the same code path before measuring arena work, including dirty-range output.
  for (let i = 0; i < 3; i += 1) {
    arena.apply(delta(marks([]), i % 2 === 0 ? changed : initial));
    arena.takeChanges();
  }
  const start = performance.now();
  arena.apply(delta(marks([]), initial));
  const changes = arena.takeChanges();
  const elapsed = performance.now() - start;
  expect(changes.columns.get('F0')).toEqual([{ start: 0, end: 10000 }]);
  expect(arena.size).toBe(10000);
  expect(elapsed).toBeLessThan(50);
  process.stdout.write(
    `Sonar MarkArena 10k-row modification: ${elapsed.toFixed(2)} ms\n`
  );
});

it('applies complete 10k-row additions and removals in less than 50 ms each', () => {
  const arena = new MarkArena(spec());
  const batch = marks(
    Array.from({ length: 10000 }, (_, i) => ({ id: BigInt(i) }))
  );
  arena.apply({ type: 'snapshot', rows: marks([]) });
  const adding = performance.now();
  arena.apply(delta(batch));
  const changes = arena.takeChanges();
  const addedMs = performance.now() - adding;
  expect(arena.size).toBe(10000);
  expect(changes.active).toEqual([{ start: 0, end: 10000 }]);
  const removal = delta(marks([]), marks([]), [...batch.rowKeys]);
  const removing = performance.now();
  arena.apply(removal);
  const retired = arena.takeChanges();
  const removedMs = performance.now() - removing;
  expect(arena.size).toBe(0);
  expect(retired.active).toEqual([{ start: 0, end: 10000 }]);
  expect(addedMs).toBeLessThan(50);
  expect(removedMs).toBeLessThan(50);
  process.stdout.write(
    `Sonar MarkArena 10k rows: add ${addedMs.toFixed(
      2
    )} ms, remove ${removedMs.toFixed(2)} ms\n`
  );
});

it('rejects undeclared levels, null identities, and duplicate ownership across updates', () => {
  const arena = new MarkArena(spec());
  arena.apply({ type: 'snapshot', rows: marks([{ id: BigInt(1) }]) });
  expect(() => arena.apply(delta(marks([{ id: BigInt(1), key: 10 }])))).toThrow(
    'DUPLICATE_MARK_IDENTITY'
  );
  expect(() =>
    arena.apply(delta(marks([{ id: BigInt(2), key: 10, lod: 4 }])))
  ).toThrow('INVALID_MARK_IDENTITY');
  expect(() =>
    arena.apply(delta(marks([{ id: BigInt('-9223372036854775808'), key: 10 }])))
  ).toThrow('INVALID_MARK_IDENTITY');
  expect(arena.size).toBe(1);
});
