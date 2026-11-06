import { getOrThrow } from '@deephaven/utils';
import type { RowKeyShifts } from '../transport/DeltaSource';

/** Readdress surviving rows atomically, retaining their values and semantic identity. */
export function remapRows<T>(
  rows: Map<number, T>,
  shifts?: RowKeyShifts
): ReadonlyMap<number, T> {
  const moved = new Map<number, T>();
  if (shifts === undefined) return moved;
  if (shifts.previous.length !== shifts.current.length) {
    throw new Error('INVALID_ROW_SHIFTS: mismatched key counts');
  }
  const previous = new Set(shifts.previous);
  if (previous.size !== shifts.previous.length) {
    throw new Error('INVALID_ROW_SHIFTS: duplicate source key');
  }
  for (let i = 0; i < shifts.previous.length; i += 1) {
    const from = shifts.previous[i];
    const to = shifts.current[i];
    if (
      !Number.isSafeInteger(from) ||
      !Number.isSafeInteger(to) ||
      !rows.has(from) ||
      moved.has(to) ||
      (rows.has(to) && !previous.has(to))
    ) {
      throw new Error(`INVALID_ROW_SHIFTS: ${from} -> ${to}`);
    }
    moved.set(to, getOrThrow(rows, from));
  }
  for (const key of shifts.previous) rows.delete(key);
  for (const [key, value] of moved) rows.set(key, value);
  return moved;
}
