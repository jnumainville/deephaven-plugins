import type { KeyEntry } from '../model/KeyIndex';
import type { AxisScale } from './AxisScale';

/** One core-defined open interval, with exact wall and cumulative business nanoseconds. */
export interface CalendarSession {
  readonly start: bigint;
  readonly end: bigint;
  readonly business: bigint;
}

/** Find the rightmost interval beginning at or before an exact coordinate. */
function floorIndex(
  values: readonly CalendarSession[],
  value: bigint,
  business: boolean
): number {
  let low = 0;
  let high = values.length;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    const entry = values[middle];
    if ((business ? entry.business : entry.start) <= value) low = middle + 1;
    else high = middle;
  }
  return Math.max(0, low - 1);
}

/** A finite core schedule provides exact, logarithmic wall/business conversion. */
export class CalendarScale {
  readonly sessions: readonly CalendarSession[];

  /** Decode and validate the finite inverse schedule once per dictionary revision. */
  constructor(entries: readonly KeyEntry[]) {
    const sessions = entries
      .map(entry => {
        const value: unknown = JSON.parse(entry.label);
        if (
          !Array.isArray(value) ||
          value.length !== 3 ||
          value.some(part => typeof part !== 'string' || !/^-?\d+$/.test(part))
        ) {
          throw new Error('INVALID_CALENDAR: malformed session breakpoint');
        }
        const [start, end, business] = value.map(part => BigInt(String(part)));
        if (end <= start) {
          throw new Error('INVALID_CALENDAR: nonpositive session');
        }
        return { start, end, business };
      })
      .sort((a, b) => (a.start < b.start ? -1 : Number(a.start !== b.start)));
    for (let i = 1; i < sessions.length; i += 1) {
      const previous = sessions[i - 1];
      const current = sessions[i];
      if (
        current.start < previous.end ||
        current.business !== previous.business + previous.end - previous.start
      ) {
        throw new Error(
          'INVALID_CALENDAR: overlapping or discontinuous schedule'
        );
      }
    }
    if (sessions.length === 0) {
      throw new Error('INVALID_CALENDAR: no open sessions');
    }
    this.sessions = sessions;
  }

  /** Closed periods collapse to the preceding close; outside coverage clamps to its edge. */
  toBusiness(value: bigint): bigint {
    const session = this.sessions[floorIndex(this.sessions, value, false)];
    const offset = value < session.start ? BigInt(0) : value - session.start;
    return (
      session.business +
      (offset > session.end - session.start
        ? session.end - session.start
        : offset)
    );
  }

  /** At a collapsed seam choose the next open; outside coverage clamps to its edge. */
  toWall(value: bigint): bigint {
    const session = this.sessions[floorIndex(this.sessions, value, true)];
    const offset =
      value < session.business ? BigInt(0) : value - session.business;
    return (
      session.start +
      (offset > session.end - session.start
        ? session.end - session.start
        : offset)
    );
  }

  /** Return only visible open-session bands; closed periods have no drawable width. */
  bands(
    scale: AxisScale,
    pixels = Infinity
  ): readonly { start: number; end: number; alternate: boolean }[] {
    if (typeof scale.origin !== 'bigint') {
      throw new Error('INVALID_CALENDAR: integer origin required');
    }
    const { origin } = scale;
    const span = scale.max - scale.min;
    const low = origin + BigInt(Math.floor(scale.min));
    const high = origin + BigInt(Math.ceil(scale.max));
    const result = [];
    for (
      let i = floorIndex(this.sessions, low, true);
      i < this.sessions.length;
      i += 1
    ) {
      const session = this.sessions[i];
      if (session.business > high) break;
      const start = (Number(session.business - origin) - scale.min) / span;
      const end =
        (Number(session.business + session.end - session.start - origin) -
          scale.min) /
        span;
      if (end > 0 && start < 1 && (end - start) * pixels >= 1) {
        result.push({
          start: Math.max(0, start),
          end: Math.min(1, end),
          alternate: i % 2 === 0,
        });
      }
    }
    return result;
  }
}

/** Convert an internal business coordinate to a public wall-clock timestamp. */
export function wallValue(
  scale: AxisScale,
  value: number | bigint
): number | bigint {
  if (scale.calendar === undefined) return value;
  if (typeof value !== 'bigint') {
    throw new Error('INVALID_CALENDAR: exact timestamp required');
  }
  return scale.calendar.toWall(value);
}

/** Convert a public wall-clock timestamp to the scale's internal business coordinate. */
export function businessValue(
  scale: AxisScale,
  value: number | bigint
): number | bigint {
  if (scale.calendar === undefined) return value;
  if (typeof value !== 'bigint') {
    throw new Error('INVALID_CALENDAR: exact timestamp required');
  }
  return scale.calendar.toBusiness(value);
}
