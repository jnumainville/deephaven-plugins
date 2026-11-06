import type {
  DeltaSource,
  RowBatch,
  TableUpdate,
} from '../transport/DeltaSource';
import { marks, spec } from './fixtures';
import { MarkArena } from '../model/MarkArena';

/** Transport drivers implement this seam to run the same snapshot/delta contract. */
export interface TransportHarness {
  source: DeltaSource;
  update: (
    rows: RowBatch,
    added?: number[],
    modified?: number[],
    removed?: number[]
  ) => void;
  disconnect: () => void;
}

/** Shared transport acceptance suite; future Flight must run this unchanged. */
export function deltaSourceContract(
  name: string,
  create: () => TransportHarness
): void {
  describe(`${name} DeltaSource conformance`, () => {
    it('delivers an empty initial snapshot before any deltas', () => {
      const harness = create();
      const updates: TableUpdate[] = [];
      harness.source.start(
        update => updates.push(update),
        error => {
          throw error;
        }
      );
      harness.update(marks([]));
      expect(updates).toEqual([{ type: 'snapshot', rows: marks([]) }]);
      harness.source.close();
    });

    it('preserves typed columns and emits only changed rows after the snapshot', () => {
      const harness = create();
      const updates: TableUpdate[] = [];
      harness.source.start(
        update => updates.push(update),
        error => {
          throw error;
        }
      );
      const original = marks([{ id: BigInt('9007199254740993'), key: 4 }]);
      harness.update(original);
      expect(updates[0]).toEqual({ type: 'snapshot', rows: original });
      const changed = marks([
        { id: BigInt('9007199254740993'), key: 4, y: 3 },
        { id: BigInt(-42), key: 20 },
      ]);
      harness.update(changed, [20], [4], []);
      expect(updates[1]).toEqual({
        type: 'delta',
        added: marks([{ id: BigInt(-42), key: 20 }]),
        modified: marks([{ id: BigInt('9007199254740993'), key: 4, y: 3 }]),
        removed: new Float64Array(),
      });
      harness.update(marks([{ id: BigInt(-42), key: 20 }]), [], [], [4]);
      expect(updates[2]).toMatchObject({
        type: 'delta',
        removed: Float64Array.of(4),
      });
      harness.source.close();
    });

    it('reports disconnects and suppresses delivery after idempotent close', () => {
      const harness = create();
      const updates = jest.fn();
      const errors = jest.fn();
      harness.source.start(updates, errors);
      harness.disconnect();
      expect(errors).toHaveBeenCalledTimes(1);
      harness.update(marks([]));
      expect(updates).not.toHaveBeenCalled();
      harness.source.close();
      harness.source.close();
    });

    it('preserves unchanged marks through insertion, removal, and shift-only updates', () => {
      const harness = create();
      const arena = new MarkArena(spec());
      harness.source.start(
        update => arena.apply(update),
        error => {
          throw error;
        }
      );
      harness.update(
        marks([
          { id: BigInt(2), key: 5 },
          { id: BigInt(3), key: 6 },
          { id: BigInt(0), key: 7 },
        ])
      );
      const stable = arena.getSlot(0, BigInt(0));
      arena.takeChanges();
      harness.update(
        marks([
          { id: BigInt(2), key: 5 },
          { id: BigInt(3), key: 6 },
          { id: BigInt(4), key: 7 },
          { id: BigInt(0), key: 8 },
        ]),
        [7],
        [],
        []
      );
      expect(arena.size).toBe(4);
      expect(arena.getSlot(0, BigInt(0))).toBe(stable);
      const inserted = arena.getSlot(0, BigInt(4));
      expect(arena.takeChanges().active).toEqual([
        { start: inserted, end: (inserted ?? -1) + 1 },
      ]);
      harness.update(
        marks([
          { id: BigInt(4), key: 6 },
          { id: BigInt(0), key: 7 },
        ]),
        [],
        [],
        [5, 6]
      );
      expect(arena.size).toBe(2);
      expect(arena.getSlot(0, BigInt(0))).toBe(stable);
      expect(arena.takeChanges().columns.size).toBe(0);
      harness.update(
        marks([
          { id: BigInt(4), key: 16 },
          { id: BigInt(0), key: 17 },
        ]),
        [],
        [],
        []
      );
      expect(arena.takeChanges().columns.size).toBe(0);
      harness.update(marks([{ id: BigInt(4), key: 16 }]), [], [], [17]);
      expect(arena.getSlot(0, BigInt(0))).toBeUndefined();
      expect(arena.getSlot(0, BigInt(4))).toBe(inserted);
      harness.source.close();
    });
  });
}
