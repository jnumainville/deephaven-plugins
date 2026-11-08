/** Keep source-ordered point/segment indices in a reusable circular GPU buffer. */
export class GroupGeometry {
  buffer?: GPUBuffer;

  capacity = 0;

  count = 0;

  start = 0;

  private slots: readonly number[] = [];

  uploadedBytes = 0;

  /** Own one group's geometry; transforms and coordinates have separate lifetimes. */
  constructor(
    private readonly device: GPUDevice,
    private readonly point: boolean
  ) {}

  /** Retain overlapping sliding-window geometry; upload only newly exposed pairs. */
  update(slots: readonly number[]): boolean {
    const count = Math.max(0, slots.length - (this.point ? 0 : 1));
    let replaced = false;
    if (count > this.capacity) {
      let capacity = Math.max(16, this.capacity);
      while (capacity < count) capacity *= 2;
      if (
        capacity * 8 > this.device.limits.maxStorageBufferBindingSize ||
        capacity * 8 > this.device.limits.maxBufferSize
      ) {
        throw new Error(
          'VRAM_BUDGET: group geometry exceeds the GPU binding limit; use LOD'
        );
      }
      this.buffer?.destroy();
      this.buffer = this.device.createBuffer({
        label: 'Sonar group geometry',
        size: capacity * 8,
        usage: GPUBufferUsage.STORAGE | GPUBufferUsage.COPY_DST,
      });
      this.capacity = capacity;
      this.start = 0;
      replaced = true;
    }
    let retained = 0;
    if (!replaced && slots.length > 0) {
      const offset = this.slots.indexOf(slots[0]);
      if (offset >= 0) {
        const overlap = Math.min(this.slots.length - offset, slots.length);
        let matches = true;
        for (let i = 0; i < overlap; i += 1) {
          if (this.slots[offset + i] !== slots[i]) {
            matches = false;
            break;
          }
        }
        if (matches) {
          this.start = (this.start + offset) % Math.max(1, this.capacity);
          retained = Math.max(0, overlap - (this.point ? 0 : 1));
        }
      }
    }
    this.count = count;
    this.slots = slots;
    if (count > retained) this.upload(retained, count);
    return replaced;
  }

  /** Fill only new pairs, splitting at the circular buffer boundary when necessary. */
  private upload(from: number, end: number): void {
    if (this.buffer === undefined) throw new Error('GEOMETRY_NOT_ALLOCATED');
    let cursor = from;
    while (cursor < end) {
      const offset = (this.start + cursor) % this.capacity;
      const length = Math.min(end - cursor, this.capacity - offset);
      const data = new Uint32Array(length * 2);
      for (let i = 0; i < length; i += 1) {
        data[i * 2] = this.slots[cursor + i];
        data[i * 2 + 1] = this.slots[cursor + i + (this.point ? 0 : 1)];
      }
      this.device.queue.writeBuffer(this.buffer, offset * 8, data);
      this.uploadedBytes += data.byteLength;
      cursor += length;
    }
  }

  /** Draw at most two contiguous spans, preserving source order across wraparound. */
  draw(pass: GPURenderPassEncoder, primitives = 1): void {
    const first = Math.min(this.count, this.capacity - this.start);
    if (first > 0) pass.draw(4, first * primitives, 0, this.start * primitives);
    if (first < this.count) {
      pass.draw(4, (this.count - first) * primitives, 0, 0);
    }
  }

  /** Release only this group's buffer. */
  dispose(): void {
    this.buffer?.destroy();
    this.buffer = undefined;
  }
}
