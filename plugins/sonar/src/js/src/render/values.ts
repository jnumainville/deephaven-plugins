import { getOrThrow } from '@deephaven/utils';
import type { MarkArena } from '../model/MarkArena';
import { joinInt64 } from '../model/int64';
import type { Channel } from '../spec/sonar-spec';

export type Scalar = number | bigint;
export const NULL_LONG = BigInt('-9223372036854775808');

/** Resolve typed storage once so hot loops do not repeatedly look up columns. */
export function channelReader(
  arena: MarkArena,
  channel: Channel
): (slot: number) => Scalar {
  if (channel.type === 'i64') {
    const high = getOrThrow(arena.columns, `${channel.slot}Hi`);
    const low = getOrThrow(arena.columns, `${channel.slot}Lo`);
    return slot => joinInt64(Number(high[slot]), Number(low[slot]));
  }
  const values = getOrThrow(arena.columns, channel.slot);
  return slot => values[slot];
}

/** Subtract before converting exact integers to doubles, retaining nearby nanoseconds. */
export function relative(value: Scalar, origin: Scalar): number {
  return typeof value === 'bigint' && typeof origin === 'bigint'
    ? Number(value - origin)
    : Number(value) - Number(origin);
}

/** Split a double into high and residual floats for cancellation-resistant shaders. */
export function splitFloat(value: number): readonly [number, number] {
  const high = Math.fround(value);
  if (
    Number.isFinite(value) &&
    (!Number.isFinite(high) || (value !== 0 && Math.abs(value) < 2 ** -126))
  ) {
    throw new Error(
      'NUMERIC_RANGE_UNSUPPORTED: coordinate exceeds normal float32 range'
    );
  }
  return [high, value - high];
}

/** Preserve a signed integer's raw high/low words for shader-side subtraction. */
export function splitInteger(value: bigint): readonly [number, number] {
  return [
    Number(BigInt.asUintN(32, value >> BigInt(32))),
    Number(BigInt.asUintN(32, value)),
  ];
}
