import type { Axis, Channel } from '../spec/sonar-spec';
import type { Extent } from './BoundsIndex';
import { relative, type Scalar } from './values';
import type { CalendarScale } from './CalendarScale';

/** Resolved numeric domain; exact origin subtraction precedes float conversion. */
export interface AxisScale {
  readonly type: Exclude<Axis['type'], 'auto'>;
  readonly origin: Scalar;
  readonly min: number;
  readonly max: number;
  readonly dtype: string;
  readonly calendar?: CalendarScale;
  /** A placeholder domain: no data and no configured range, so draw no ticks. */
  readonly empty?: true;
}

/** Infer temporal/category scales without depending on coordinate orientation. */
export function axisType(axis: Axis, channel: Channel): AxisScale['type'] {
  if (axis.type !== 'auto') return axis.type;
  if (channel.type === 'cat') return 'category';
  return /Instant|ZonedDateTime|LocalDate|LocalTime/.test(channel.dtype)
    ? 'time'
    : 'linear';
}

/** Project relative data into a log or linear domain shared by CPU ticks and WGSL. */
export function project(
  offset: number,
  origin: Scalar,
  type: AxisScale['type']
): number {
  return type === 'log'
    ? Math.log1p(offset / Number(origin)) / Math.LN10
    : offset;
}

/** Resolve a padded autorange or explicit range, keeping int64 time origins exact. */
export function makeScale(
  axis: Axis,
  channel: Channel,
  extent?: Extent,
  calendar?: CalendarScale
): AxisScale {
  const type = axisType(axis, channel);
  let bounds = extent ?? (type === 'log' ? [1, 10] : [0, 1]);
  const configured = axis.options.range;
  if (configured !== undefined) {
    if (
      !Array.isArray(configured) ||
      configured.length !== 2 ||
      configured.some(
        value => typeof value !== 'number' && typeof value !== 'string'
      )
    ) {
      throw new Error(
        'INVALID_AXIS_RANGE: expected two numbers or exact integer strings'
      );
    }
    const parsed = configured.map(value => {
      if (
        String(value).trim() === '' ||
        (channel.type === 'i64' && !/^[+-]?\d+$/.test(String(value)))
      ) {
        throw new Error(
          'INVALID_AXIS_RANGE: expected finite numbers or exact integer strings'
        );
      }
      const raw =
        channel.type === 'i64' ? BigInt(String(value)) : Number(value);
      return calendar !== undefined && typeof raw === 'bigint'
        ? calendar.toBusiness(raw)
        : raw;
    });
    if (
      parsed.some(
        value => typeof value === 'number' && !Number.isFinite(value)
      ) ||
      parsed[0] >= parsed[1] ||
      (type === 'log' && parsed[0] <= 0)
    ) {
      throw new Error(
        'INVALID_AXIS_RANGE: expected an increasing finite domain'
      );
    }
    bounds = [parsed[0], parsed[1]];
  }
  const origin = bounds[0];
  let min = project(relative(bounds[0], origin), origin, type);
  let max = project(relative(bounds[1], origin), origin, type);
  if (!Number.isFinite(min) || !Number.isFinite(max)) {
    throw new Error('INVALID_AXIS_RANGE: domain cannot be represented');
  }
  const padding =
    min === max
      ? Math.max(Math.abs(min) * 0.05, type === 'log' ? 0.05 : 1)
      : (max - min) * (type === 'category' ? 0 : 0.04);
  if (configured === undefined) {
    min -= padding;
    max += padding;
  }
  if (
    !Number.isFinite(Math.fround(min)) ||
    !Number.isFinite(Math.fround(max)) ||
    Math.fround(min) >= Math.fround(max)
  ) {
    throw new Error(
      'NUMERIC_RANGE_UNSUPPORTED: axis domain cannot be represented on this GPU'
    );
  }
  return {
    type,
    origin,
    min,
    max,
    dtype: channel.dtype,
    ...(calendar === undefined ? {} : { calendar }),
    ...(extent === undefined && configured === undefined
      ? { empty: true as const }
      : {}),
  };
}

/** Copy a scale onto an explicit domain, which is never a placeholder. */
export function withDomain(
  scale: AxisScale,
  origin: Scalar,
  min: number,
  max: number
): AxisScale {
  const { empty, ...rest } = scale;
  return { ...rest, origin, min, max };
}

/** Move or zoom a domain in transformed space without touching mark buffers. */
export function navigateScale(
  scale: AxisScale,
  anchor: number,
  factor: number,
  shift = 0
): AxisScale {
  const span = scale.max - scale.min;
  const center = scale.min + span * anchor;
  let min = center + (scale.min - center) * factor + shift * span;
  let max = center + (scale.max - center) * factor + shift * span;
  if (!Number.isFinite(min) || !Number.isFinite(max) || max <= min) {
    return scale;
  }
  let { origin } = scale;
  if (scale.type !== 'log') {
    const midpoint = min * 0.5 + max * 0.5;
    if (typeof origin === 'bigint') {
      const offset = BigInt(Math.round(midpoint));
      origin += offset;
      min -= Number(offset);
      max -= Number(offset);
    } else {
      const rebased = origin + midpoint;
      min -= rebased - origin;
      max -= rebased - origin;
      origin = rebased;
    }
  }
  if (Math.fround(min) >= Math.fround(max)) return scale;
  return withDomain(scale, origin, min, max);
}

/** Turn transformed tick positions back into exact data values for formatters. */
export function scaleValue(scale: AxisScale, position: number): Scalar {
  const offset =
    scale.type === 'log'
      ? Number(scale.origin) * Math.expm1(position * Math.LN10)
      : position;
  return typeof scale.origin === 'bigint'
    ? scale.origin + BigInt(Math.round(offset))
    : scale.origin + offset;
}

/** Locate an exact data value as a 0..1 fraction of the visible domain (inverse of scaleValue). */
export function scaleFraction(scale: AxisScale, value: Scalar): number {
  const position = project(
    relative(value, scale.origin),
    scale.origin,
    scale.type
  );
  return (position - scale.min) / (scale.max - scale.min);
}
