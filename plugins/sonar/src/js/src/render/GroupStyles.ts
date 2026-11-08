import type { DrawGroup } from './Backend';
import type { KeyIndex } from '../model/KeyIndex';

/** Assign underlying groups independently of legend filtering or trace visibility. */
export class GroupStyles {
  readonly slots = new Map<bigint, number>();

  constructor(private readonly keys: KeyIndex) {}

  update(groups: Iterable<DrawGroup>, persistent: boolean): void {
    this.slots.clear();
    for (const group of groups) {
      const id = group.group ?? BigInt(0);
      if (group.slots.length > 0 && !this.slots.has(id)) {
        this.slots.set(
          id,
          persistent
            ? this.keys.paletteSlot(id) ?? this.slots.size
            : this.slots.size
        );
      }
    }
  }
}
