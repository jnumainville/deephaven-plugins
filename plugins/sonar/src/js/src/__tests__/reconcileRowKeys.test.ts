/** @jest-environment node */
import { reconcileRowKeys } from '../transport/jsapi/reconcileRowKeys';
import { remapRows } from '../model/remapRows';

it('reconciles opposite shift directions around removals and additions', () => {
  const shifts = reconcileRowKeys(
    Float64Array.of(1, 2, 8, 9),
    Float64Array.of(0, 3, 5, 6),
    Float64Array.of(3),
    Float64Array.of(2)
  );
  const rows = new Map([
    [1, 'a'],
    [8, 'b'],
    [9, 'c'],
  ]);
  remapRows(rows, shifts);
  expect([...rows]).toEqual([
    [0, 'a'],
    [5, 'b'],
    [6, 'c'],
  ]);
  expect(() =>
    reconcileRowKeys(
      Float64Array.of(1),
      new Float64Array(),
      new Float64Array(),
      new Float64Array()
    )
  ).toThrow('INVALID_ROW_SET');
});

it.each([
  [
    [1, 1],
    [2, 3],
  ],
  [
    [1, 2],
    [3, 3],
  ],
  [[1], [2]],
  [[7], [8]],
  [[1], [2 ** 53]],
  [[1, 2], [3]],
])(
  'rejects invalid key remaps without mutating rows (%j -> %j)',
  (from, to) => {
    const rows = new Map([
      [1, 'a'],
      [2, 'b'],
    ]);
    expect(() =>
      remapRows(rows, {
        previous: Float64Array.from(from),
        current: Float64Array.from(to),
      })
    ).toThrow('INVALID_ROW_SHIFTS');
    expect([...rows]).toEqual([
      [1, 'a'],
      [2, 'b'],
    ]);
  }
);
