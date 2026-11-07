import { getOrThrow } from '@deephaven/utils';
import type { MarkArena, ArenaChanges } from '../model/MarkArena';
import type { Channel } from '../spec/sonar-spec';
import { channelReader, NULL_LONG, type Scalar } from './values';

export type Extent = readonly [Scalar, Scalar];
const BLOCK_SIZE = 1024;

/** Cache block extrema so modifications rescan touched blocks, not the whole table. */
export class BoundsIndex {
  private readonly blocks = new Map<number, Extent>();

  private initialized = false;

  /** Track one layer/channel; inactive slots and nonzero LOD rows are excluded. */
  constructor(
    private readonly arena: MarkArena,
    private readonly layer: number,
    private readonly channel: Channel,
    private readonly positive: boolean
  ) {}

  /** Refresh affected blocks and reduce their cached extrema for autorange. */
  update(changes: ArenaChanges): Extent | undefined {
    const touched = new Set<number>();
    if (!this.initialized || changes.resized) {
      for (let slot = 0; slot < this.arena.active.length; slot += BLOCK_SIZE) {
        touched.add(slot / BLOCK_SIZE);
      }
      this.initialized = true;
    } else {
      const names =
        this.channel.type === 'i64'
          ? [`${this.channel.slot}Hi`, `${this.channel.slot}Lo`]
          : [this.channel.slot];
      names.push('Layer', 'Lod');
      const ranges = [...changes.active];
      for (const name of names) {
        ranges.push(...(changes.columns.get(name) ?? []));
      }
      for (const range of ranges) {
        for (
          let block = Math.floor(range.start / BLOCK_SIZE);
          block <= Math.floor((range.end - 1) / BLOCK_SIZE);
          block += 1
        ) {
          touched.add(block);
        }
      }
    }
    const read = channelReader(this.arena, this.channel);
    const layers = getOrThrow(this.arena.columns, 'Layer');
    const levels = getOrThrow(this.arena.columns, 'Lod');
    for (const block of touched) {
      let minimum: Scalar | undefined;
      let maximum: Scalar | undefined;
      const end = Math.min(this.arena.active.length, (block + 1) * BLOCK_SIZE);
      for (let slot = block * BLOCK_SIZE; slot < end; slot += 1) {
        if (
          !this.arena.active[slot] ||
          layers[slot] !== this.layer ||
          levels[slot] !== 0
        ) {
          continue;
        }
        const value = read(slot);
        if (
          value === NULL_LONG ||
          (typeof value === 'number' && !Number.isFinite(value)) ||
          (this.positive && value <= 0)
        ) {
          continue;
        }
        if (minimum === undefined || value < minimum) minimum = value;
        if (maximum === undefined || value > maximum) maximum = value;
      }
      if (minimum === undefined || maximum === undefined) {
        this.blocks.delete(block);
      } else this.blocks.set(block, [minimum, maximum]);
    }
    let result: Extent | undefined;
    for (const [minimum, maximum] of this.blocks.values()) {
      result =
        result === undefined
          ? [minimum, maximum]
          : [
              minimum < result[0] ? minimum : result[0],
              maximum > result[1] ? maximum : result[1],
            ];
    }
    return result;
  }
}
