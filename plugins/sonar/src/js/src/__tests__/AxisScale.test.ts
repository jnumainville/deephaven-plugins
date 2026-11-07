/** @jest-environment node */
import { makeScale, navigateScale, scaleValue } from '../render/AxisScale';
import { BoundsIndex } from '../render/BoundsIndex';
import { MarkArena } from '../model/MarkArena';
import { splitFloat, splitInteger } from '../render/values';
import { delta, marks, spec } from './fixtures';

it('subtracts int64 origins before conversion and preserves adjacent modern nanoseconds', () => {
  const channel = {
    ...spec().layers[0].channels.x,
    dtype: 'java.time.Instant',
  };
  const origin = BigInt('1794000000000000000');
  const scale = makeScale({ type: 'time', side: null, options: {} }, channel, [
    origin,
    origin + BigInt(10),
  ]);
  expect(scale.origin).toBe(origin);
  expect(scaleValue(scale, 1)).toBe(origin + BigInt(1));
  const zoomed = navigateScale(scale, 0.5, 0.5);
  expect(scaleValue(zoomed, (zoomed.min + zoomed.max) / 2)).toBe(
    origin + BigInt(5)
  );
  expect(splitInteger(BigInt('-1'))).toEqual([4294967295, 4294967295]);
  const [high, low] = splitFloat(1000000000000.25);
  expect(high + low).toBe(1000000000000.25);
  expect(() => splitFloat(1e100)).toThrow('NUMERIC_RANGE_UNSUPPORTED');
  expect(() => splitFloat(1e-100)).toThrow('NUMERIC_RANGE_UNSUPPORTED');
});

it('handles positive log domains, constants, explicit exact ranges and invalid input', () => {
  const { x, y } = spec().layers[0].channels;
  const axis = { type: 'log', side: null, options: {} } as const;
  const log = makeScale(axis, y, [1, 100]);
  expect(scaleValue(log, 1)).toBeCloseTo(10);
  const linear = makeScale({ ...axis, type: 'linear' }, y, [7, 7]);
  expect(linear.max).toBeGreaterThan(linear.min);
  const exact = makeScale(
    {
      ...axis,
      type: 'linear',
      options: { range: ['9007199254740993', '9007199254740995'] },
    },
    x
  );
  expect(exact.origin).toBe(BigInt('9007199254740993'));
  expect([exact.min, exact.max]).toEqual([0, 2]);
  expect(() => makeScale({ ...axis, options: { range: [0, 3] } }, y)).toThrow(
    'INVALID_AXIS_RANGE'
  );
  expect(() => makeScale({ ...axis, options: { range: [2, 1] } }, y)).toThrow(
    'INVALID_AXIS_RANGE'
  );
});

it('updates cached block bounds for modifications, removals, nulls and layer changes', () => {
  const arena = new MarkArena(spec());
  const bounds = new BoundsIndex(arena, 0, spec().layers[0].channels.y, false);
  arena.apply({
    type: 'snapshot',
    rows: marks([
      { id: BigInt(1), y: -3 },
      { id: BigInt(2), y: 9 },
    ]),
  });
  expect(bounds.update(arena.takeChanges())).toEqual([-3, 9]);
  arena.apply(delta(marks([]), marks([{ id: BigInt(2), key: 1, y: 5 }]), [0]));
  expect(bounds.update(arena.takeChanges())).toEqual([5, 5]);
  arena.apply(delta(marks([]), marks([{ id: BigInt(2), key: 1, y: NaN }])));
  expect(bounds.update(arena.takeChanges())).toBeUndefined();
  const positive = new BoundsIndex(arena, 0, spec().layers[0].channels.y, true);
  arena.apply(delta(marks([]), marks([{ id: BigInt(2), key: 1, y: -5 }])));
  expect(positive.update(arena.takeChanges())).toBeUndefined();
});
