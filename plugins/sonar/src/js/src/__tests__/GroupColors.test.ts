/** @jest-environment node */
import { GroupStyles } from '../render/GroupStyles';
import { KeyIndex } from '../model/KeyIndex';
import type { DrawGroup } from '../render/Backend';
import { keys } from './fixtures';

it('assigns distinct consecutive slots despite hash modulo collisions and compacts drawn groups', () => {
  const index = new KeyIndex();
  const ids = [BigInt(11), BigInt(21), BigInt(31)];
  index.apply({ type: 'snapshot', rows: keys(ids.map(id => ({ id }))) });
  const colors = new GroupStyles(index);
  const groups: DrawGroup[] = ids.map((group, i) => ({
    id: `0/0/${group}`,
    group,
    layer: 0,
    slots: [i],
    point: true,
    palette: i,
  }));
  colors.update(groups, false);
  expect([...colors.slots.values()]).toEqual([0, 1, 2]);
  colors.update(groups.slice(1), false);
  expect([...colors.slots.entries()]).toEqual([
    [ids[1], 0],
    [ids[2], 1],
  ]);
  colors.update([groups[2]], false);
  expect(colors.slots.get(ids[2])).toBe(0);
  colors.update([groups[2]], true);
  expect(colors.slots.get(ids[2])).toBe(2);
  colors.update([...groups, { ...groups[1], id: '1/0/21', layer: 1 }], false);
  expect(colors.slots.size).toBe(3);
  const original = [...colors.slots.entries()];
  colors.update(
    [...groups]
      .reverse()
      .map(group => ({ ...group, id: `0/4/${group.group}` })),
    false
  );
  expect([...colors.slots.entries()]).toEqual(original);
  colors.update([groups[2]], false, [0]);
  expect([...colors.slots.entries()]).toEqual(original);
  index.apply({ type: 'snapshot', rows: keys([{ id: ids[2] }]) });
  colors.update([groups[2]], false, [0]);
  expect([...colors.slots.entries()]).toEqual([[ids[2], 0]]);
});
