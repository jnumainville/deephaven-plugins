/** @jest-environment node */
import { KeyIndex } from '../model/KeyIndex';
import { keys } from './fixtures';

it('keeps constant-time trace lookups and one palette slot for a group across layers', () => {
  const index = new KeyIndex();
  index.apply({
    type: 'snapshot',
    rows: keys([
      { id: BigInt(10), label: 'SYM', layer: 0 },
      { id: BigInt(10), label: 'SYM', layer: 1 },
      { id: BigInt(20), label: 'Other' },
    ]),
  });
  expect(index.group(1, BigInt(10))?.label).toBe('SYM');
  expect(index.paletteSlot(BigInt(10))).toBe(0);
  expect(index.paletteSlot(BigInt(20))).toBe(1);
  const { revision } = index;
  index.apply({
    type: 'delta',
    removed: new Float64Array(),
    added: keys([]),
    modified: keys([]),
  });
  expect(index.revision).toBe(revision);
  index.apply({ type: 'snapshot', rows: keys([{ id: BigInt(20) }]) });
  expect(index.group(0, BigInt(10))).toBeUndefined();
  index.apply({ type: 'snapshot', rows: keys([{ id: BigInt(10) }]) });
  expect(index.paletteSlot(BigInt(10))).toBe(0);
});

it('retains category slots across display reorder and distinguishes axes and null labels', () => {
  const index = new KeyIndex();
  index.apply({
    type: 'snapshot',
    rows: keys([
      { id: BigInt(10), kind: 1, axis: 'x', label: 'null' },
      { id: BigInt(20), kind: 1, axis: 'x', label: '' },
      { id: BigInt(10), kind: 1, axis: 'y', label: 'null' },
    ]),
  });
  expect(index.categorySlot(0, 'x', BigInt(20))).toBe(1);
  index.apply({
    type: 'delta',
    removed: Float64Array.of(0),
    added: keys([]),
    modified: keys([
      { id: BigInt(20), kind: 1, axis: 'x', row: 1, order: BigInt(-1) },
    ]),
  });
  expect(index.category(0, 'x', BigInt(10))).toBeUndefined();
  expect(index.category(0, 'y', BigInt(10))).toBeDefined();
  expect(index.categorySlot(0, 'x', BigInt(20))).toBe(1);
  expect(index.category(0, 'x', BigInt(20))?.order).toBe(BigInt(-1));
});

it('rejects hash collisions across snapshots without mutating the live dictionary', () => {
  const index = new KeyIndex();
  index.apply({
    type: 'snapshot',
    rows: keys([{ id: BigInt(1), key: 'first' }]),
  });
  expect(() =>
    index.apply({
      type: 'snapshot',
      rows: keys([{ id: BigInt(1), key: 'second' }]),
    })
  ).toThrow('GROUP_HASH_COLLISION');
  expect(index.group(0, BigInt(1))?.key).toBe('first');
});

it('retains dictionary ownership and palette slots through simultaneous physical shifts', () => {
  const index = new KeyIndex();
  index.apply({
    type: 'snapshot',
    rows: keys([
      { id: BigInt(10), row: 0 },
      { id: BigInt(20), row: 1 },
      { id: BigInt(10), row: 2 },
    ]),
  });
  index.apply({
    type: 'delta',
    removed: Float64Array.of(0),
    added: keys([]),
    modified: keys([]),
    shifted: {
      previous: Float64Array.of(1, 2),
      current: Float64Array.of(0, 1),
    },
  });
  expect(index.size).toBe(2);
  expect(index.group(0, BigInt(10))).toBeDefined();
  expect(index.group(0, BigInt(20))).toBeDefined();
  index.apply({
    type: 'delta',
    removed: Float64Array.of(1),
    added: keys([]),
    modified: keys([]),
  });
  expect(index.group(0, BigInt(10))).toBeUndefined();
  expect(index.group(0, BigInt(20))).toBeDefined();
  expect(index.paletteSlot(BigInt(10))).toBe(0);
});
