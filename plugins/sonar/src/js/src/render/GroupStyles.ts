import type { DrawGroup } from './Backend';
import type { KeyIndex } from '../model/KeyIndex';

/** Assign underlying groups independently of legend filtering or trace visibility. */
export class GroupStyles {
  readonly slots = new Map<bigint, number>();

  constructor(private readonly keys: KeyIndex) {}

  /** Compact source groups, never viewport membership or physical LOD row ordering. */
  update(
    groups: Iterable<DrawGroup>,
    persistent: boolean,
    sourceLayers: readonly number[] = []
  ): void {
    this.slots.clear();
    const active = new Map<bigint, number>();
    for (const group of groups) {
      const id = group.group ?? BigInt(0);
      if (group.slots.length > 0) active.set(id, group.palette);
    }
    for (const layer of sourceLayers) {
      for (const group of this.keys.groupEntries(layer)) {
        active.set(group.id, this.keys.paletteSlot(group.id) ?? 0);
      }
    }
    for (const [id] of [...active].sort((a, b) => a[1] - b[1])) {
      this.slots.set(
        id,
        persistent
          ? this.keys.paletteSlot(id) ?? this.slots.size
          : this.slots.size
      );
    }
  }
}
