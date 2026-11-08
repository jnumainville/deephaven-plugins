/* eslint-disable no-await-in-loop -- Bounded asynchronous chunks intentionally yield to input. */
import type { Scalar } from './values';

function yieldInput(): Promise<void> {
  return new Promise(resolve => {
    setTimeout(resolve, 0);
  });
}

/** Sorted source values, built outside pointer handling; lookups are O(log n). */
export class XHoverIndex {
  private slots = new Uint32Array(0);

  private values: Float64Array | BigInt64Array = new Float64Array(0);

  private generation = 0;

  ready = false;

  /** Yield between bounded sorted runs and merges; cancel obsolete/closed builds. */
  async build(
    slots: readonly number[],
    read: (slot: number) => Scalar
  ): Promise<void> {
    this.generation += 1;
    const { generation } = this;
    this.ready = false;
    await yieldInput();
    if (generation !== this.generation) return;
    const values: Scalar[] = [];
    const owners: number[] = [];
    for (let start = 0; start < slots.length; start += 8192) {
      for (const slot of slots.slice(start, start + 8192)) {
        const value = read(slot);
        if (
          (typeof value === 'bigint' &&
            value !== BigInt('-9223372036854775808')) ||
          (typeof value === 'number' && Number.isFinite(value))
        ) {
          values.push(value);
          owners.push(slot);
        }
      }
      await yieldInput();
      if (generation !== this.generation) return;
    }
    let order = Uint32Array.from({ length: values.length }, (_, i) => i);
    const compare = (a: number, b: number): number =>
      values[a] < values[b]
        ? -1
        : Number(values[a] > values[b]) || owners[a] - owners[b];
    for (let start = 0; start < order.length; start += 8192) {
      order.subarray(start, start + 8192).sort(compare);
      await yieldInput();
      if (generation !== this.generation) return;
    }
    for (let run = 8192; run < order.length; run *= 2) {
      const merged = new Uint32Array(order.length);
      for (let start = 0; start < order.length; start += run * 2) {
        let left = start;
        const middle = Math.min(start + run, order.length);
        let right = middle;
        const end = Math.min(start + run * 2, order.length);
        for (let out = start; out < end; out += 1) {
          if (
            right >= end ||
            (left < middle && compare(order[left], order[right]) <= 0)
          ) {
            merged[out] = order[left];
            left += 1;
          } else {
            merged[out] = order[right];
            right += 1;
          }
          if ((out + 1) % 8192 === 0) {
            await yieldInput();
            if (generation !== this.generation) return;
          }
        }
      }
      order = merged;
    }
    const sorted =
      typeof values[0] === 'bigint'
        ? new BigInt64Array(order.length)
        : new Float64Array(order.length);
    const addresses = new Uint32Array(order.length);
    for (let start = 0; start < order.length; start += 8192) {
      for (let i = start; i < Math.min(start + 8192, order.length); i += 1) {
        addresses[i] = owners[order[i]];
        if (sorted instanceof BigInt64Array) {
          sorted[i] = BigInt(values[order[i]]);
        } else sorted[i] = Number(values[order[i]]);
      }
      await yieldInput();
      if (generation !== this.generation) return;
    }
    this.values = sorted;
    this.slots = addresses;
    this.ready = true;
  }

  /** Return bracketing marks so the caller can choose by screen-space distance. */
  query(value: Scalar): readonly number[] {
    if (!this.ready || this.slots.length === 0) return [];
    let low = 0;
    let high = this.values.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (this.values[middle] < value) low = middle + 1;
      else high = middle;
    }
    const positions = new Set([
      Math.max(0, low - 1),
      Math.min(this.slots.length - 1, low),
    ]);
    return [...positions].map(index => this.slots[index]);
  }

  close(): void {
    this.generation += 1;
    this.ready = false;
    this.slots = new Uint32Array(0);
    this.values = new Float64Array(0);
  }
}
