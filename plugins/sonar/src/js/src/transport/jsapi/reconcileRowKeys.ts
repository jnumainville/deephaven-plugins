import type { RowKeyShifts } from '../DeltaSource';

/**
 * Infer omitted JS API shifts by matching surviving keys in source order.
 * This scans row keys, not cells; a shift-aware transport can skip this step.
 */
export function reconcileRowKeys(
  previous: Float64Array,
  current: Float64Array,
  added: Float64Array,
  removed: Float64Array
): RowKeyShifts {
  const additions = new Set(added);
  const removals = new Set(removed);
  const from: number[] = [];
  const to: number[] = [];
  let before = 0;
  let after = 0;
  while (before < previous.length || after < current.length) {
    while (before < previous.length && removals.has(previous[before])) {
      before += 1;
    }
    while (after < current.length && additions.has(current[after])) {
      after += 1;
    }
    if (before === previous.length && after === current.length) break;
    if (before === previous.length || after === current.length) {
      throw new Error('INVALID_ROW_SET: surviving row counts differ');
    }
    if (previous[before] !== current[after]) {
      from.push(previous[before]);
      to.push(current[after]);
    }
    before += 1;
    after += 1;
  }
  return { previous: Float64Array.from(from), current: Float64Array.from(to) };
}
