import { getOrThrow } from '@deephaven/utils';
import type { ArenaChanges, MarkArena, SlotRange } from '../model/MarkArena';
import type { Channel } from '../spec/sonar-spec';
import { splitFloat } from './values';

/** Own persistent channel buffers; pack only dirty ranges into shader-readable words. */
export class GpuColumns {
  private readonly buffers = new Map<string, GPUBuffer>();

  private capacity = 0;

  /** Report actual allocated channel storage, excluding driver-private overhead. */
  get bytes(): number {
    return this.buffers.size * Math.max(8, this.capacity * 8);
  }

  /** Bind resource ownership to a device, never to the page's shared lifetime. */
  constructor(private readonly device: GPUDevice) {}

  /** Release stale bindings after arena growth; the caller then refreshes bind groups. */
  resize(capacity: number): boolean {
    if (this.capacity === capacity) return false;
    this.dispose();
    this.capacity = capacity;
    return true;
  }

  /** Update one coordinate column, preserving raw int64 words and category positions. */
  sync(
    id: string,
    channel: Channel,
    arena: MarkArena,
    changes: ArenaChanges,
    categories: ReadonlyMap<bigint, number>,
    categoriesChanged: boolean
  ): GPUBuffer {
    let buffer = this.buffers.get(id);
    const fresh = buffer === undefined;
    if (buffer === undefined) {
      const size = Math.max(8, this.capacity * 8);
      if (
        size > this.device.limits.maxStorageBufferBindingSize ||
        size > this.device.limits.maxBufferSize
      ) {
        throw new Error(
          `VRAM_BUDGET: channel ${id} needs ${size} bytes; use a filtered table or LOD`
        );
      }
      buffer = this.device.createBuffer({
        label: `Sonar ${id}`,
        size,
        usage: GPUBufferUsage.STORAGE | GPUBufferUsage.COPY_DST,
      });
      this.buffers.set(id, buffer);
    }
    let ranges: readonly SlotRange[];
    if (fresh || (channel.type === 'cat' && categoriesChanged)) {
      ranges = [{ start: 0, end: this.capacity }];
    } else if (channel.type === 'i64') {
      // Either word can change independently; duplicate writes are avoided by coalescing.
      const sorted = [
        ...(changes.columns.get(`${channel.slot}Hi`) ?? []),
        ...(changes.columns.get(`${channel.slot}Lo`) ?? []),
      ].sort((a, b) => a.start - b.start);
      const joined: { start: number; end: number }[] = [];
      for (const range of sorted) {
        const last = joined[joined.length - 1];
        if (last !== undefined && last.end >= range.start) {
          last.end = Math.max(last.end, range.end);
        } else joined.push({ ...range });
      }
      ranges = joined;
    } else ranges = changes.columns.get(channel.slot) ?? [];
    for (const range of ranges) {
      const data = new ArrayBuffer((range.end - range.start) * 8);
      const integers = new Uint32Array(data);
      const floats = new Float32Array(data);
      if (channel.type === 'i64') {
        const high = getOrThrow(arena.columns, `${channel.slot}Hi`);
        const low = getOrThrow(arena.columns, `${channel.slot}Lo`);
        for (let slot = range.start; slot < range.end; slot += 1) {
          integers[(slot - range.start) * 2] = Number(high[slot]);
          integers[(slot - range.start) * 2 + 1] = Number(low[slot]);
        }
      } else {
        const source = getOrThrow(arena.columns, channel.slot);
        for (let slot = range.start; slot < range.end; slot += 1) {
          const value = source[slot];
          const numeric =
            channel.type === 'cat' && typeof value === 'bigint'
              ? categories.get(value) ?? NaN
              : Number(value);
          const [high, low] = splitFloat(numeric);
          floats[(slot - range.start) * 2] = high;
          floats[(slot - range.start) * 2 + 1] = low;
        }
      }
      this.device.queue.writeBuffer(buffer, range.start * 8, data);
    }
    return buffer;
  }

  /** Destroy only figure-owned resources; the shared GPUDevice remains live. */
  dispose(): void {
    this.buffers.forEach(buffer => buffer.destroy());
    this.buffers.clear();
  }
}
