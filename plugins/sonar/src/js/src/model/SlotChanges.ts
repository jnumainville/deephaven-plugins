import type { SlotRange } from './MarkArena';

/** Accumulate contiguous dirty runs without one Set entry per changed cell. */
export class SlotChanges {
  private runs: { start: number; end: number }[] = [];

  /** Extend the latest run when writes are sequential; preserve arbitrary slot order. */
  add(slot: number): void {
    const last = this.runs[this.runs.length - 1];
    if (last !== undefined && slot >= last.start && slot <= last.end) {
      last.end = Math.max(last.end, slot + 1);
    } else this.runs.push({ start: slot, end: slot + 1 });
  }

  /** Mark a bulk copy without visiting each cell solely to track dirtiness. */
  addRange(start: number, end: number): void {
    if (end > start) this.runs.push({ start, end });
  }

  /** Drain sorted disjoint ranges, merging overlapping or reversed write runs. */
  take(): SlotRange[] {
    const sorted = this.runs.sort((a, b) => a.start - b.start);
    this.runs = [];
    const result: { start: number; end: number }[] = [];
    for (const range of sorted) {
      const last = result[result.length - 1];
      if (last !== undefined && range.start <= last.end) {
        last.end = Math.max(last.end, range.end);
      } else result.push({ ...range });
    }
    return result;
  }
}
