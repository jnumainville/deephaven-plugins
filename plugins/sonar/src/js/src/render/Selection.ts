import type { MarkArena } from '../model/MarkArena';
import { joinInt64 } from '../model/int64';

/** Retain semantic identities, not recycled arena slots, across ticking updates. */
export class Selection {
  slots: ReadonlySet<number> | undefined;

  private identities: { layer: number; row: bigint; lod: number }[] = [];

  /** Capture the current selected rows without retaining their payloads. */
  set(arena: MarkArena, slots: readonly number[]): void {
    const layers = arena.columns.get('Layer');
    const levels = arena.columns.get('Lod');
    const high = arena.columns.get('RowIdHi');
    const low = arena.columns.get('RowIdLo');
    this.identities = slots.map(slot => ({
      layer: Number(layers?.[slot]),
      lod: Number(levels?.[slot]),
      row: joinInt64(Number(high?.[slot]), Number(low?.[slot])),
    }));
    this.slots = new Set(slots);
  }

  /** Drop removed identities so a subsequently recycled slot is never selected. */
  refresh(arena: MarkArena): void {
    const previous = this.slots;
    if (previous === undefined) return;
    const slots = new Set<number>();
    this.identities = this.identities.filter(({ layer, row, lod }) => {
      const slot = arena.getSlot(layer, row, lod);
      if (slot === undefined) return false;
      slots.add(slot);
      return true;
    });
    if (
      slots.size !== previous.size ||
      [...slots].some(slot => !previous.has(slot))
    ) {
      this.slots = slots;
    }
  }

  /** Disable dimming without allocating any selection storage. */
  clear(): void {
    this.identities = [];
    this.slots = undefined;
  }
}
