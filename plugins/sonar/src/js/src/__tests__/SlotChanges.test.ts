/** @jest-environment node */
import { SlotChanges } from '../model/SlotChanges';

it('coalesces sequential, duplicate, reversed and bulk writes and drains exactly once', () => {
  const changes = new SlotChanges();
  for (const slot of [5, 6, 6, 3, 2, 9, 10]) changes.add(slot);
  changes.addRange(4, 9);
  expect(changes.take()).toEqual([{ start: 2, end: 11 }]);
  expect(changes.take()).toEqual([]);
});
