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
  const from: number[] = [];
  const to: number[] = [];
  let before = 0;
  let after = 0;
  let addition = 0;
  let removal = 0;
  while (before < previous.length || after < current.length) {
    while (
      before < previous.length &&
      removal < removed.length &&
      previous[before] === removed[removal]
    ) {
      before += 1;
      removal += 1;
    }
    while (
      after < current.length &&
      addition < added.length &&
      current[after] === added[addition]
    ) {
      after += 1;
      addition += 1;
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
  if (addition !== added.length || removal !== removed.length) {
    throw new Error(
      'INVALID_ROW_SET: additions/removals are not ordered members of their row sets'
    );
  }
  return { previous: Float64Array.from(from), current: Float64Array.from(to) };
}
