/** @jest-environment node */
import { XHoverIndex } from '../render/XHoverIndex';

it('brackets unsorted values and exact nanosecond integers, excluding nulls', async () => {
  const index = new XHoverIndex();
  const origin = BigInt('1700000000000000000');
  const values = [
    origin + BigInt(3),
    origin,
    origin + BigInt(1),
    BigInt('-9223372036854775808'),
  ];
  await index.build([0, 1, 2, 3], slot => values[slot]);
  expect(index.query(origin + BigInt(2))).toEqual([2, 0]);
  expect(index.query(origin)).toEqual([1]);
  index.close();
  expect(index.query(origin)).toEqual([]);
});

it('cancels obsolete builds and replaces modified values', async () => {
  const index = new XHoverIndex();
  const old = index.build([0, 1], slot => slot);
  const next = index.build([1, 2], slot => 10 + slot);
  await Promise.all([old, next]);
  expect(index.query(10)).toEqual([1]);
  const pending = index.build([0], () => 0);
  index.close();
  await pending;
  expect(index.ready).toBe(false);
});

it('queries one million marks below 1 ms without reading source rows', async () => {
  const count = 1000000;
  const index = new XHoverIndex();
  let reads = 0;
  await index.build(
    Array.from({ length: count }, (_, i) => i),
    slot => {
      reads += 1;
      return slot;
    }
  );
  expect(reads).toBe(count);
  const durations: number[] = [];
  for (let i = 0; i < 1000; i += 1) {
    const started = performance.now();
    expect(index.query(i * 997 + 0.5)).toHaveLength(2);
    durations.push(performance.now() - started);
  }
  durations.sort((a, b) => a - b);
  process.stdout.write(
    `Sonar 1M x-hover p95: ${durations[950].toFixed(4)} ms\n`
  );
  expect(durations[950]).toBeLessThan(1);
  expect(reads).toBe(count);
  index.close();
}, 20000);
