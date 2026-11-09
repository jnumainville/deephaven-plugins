import { column, type RowBatch } from '../transport/DeltaSource';
import { joinInt64 } from './int64';

/** Identify a logical row independently of physical keys, including its LOD. */
export function identity(batch: RowBatch, index: number): string {
  const layer = column(batch, 'Layer')[index];
  const lod = column(batch, 'Lod')[index];
  const high = column(batch, 'RowIdHi')[index];
  const low = column(batch, 'RowIdLo')[index];
  if (
    typeof layer !== 'number' ||
    typeof lod !== 'number' ||
    typeof high !== 'number' ||
    typeof low !== 'number' ||
    layer < 0 ||
    lod < 0
  ) {
    throw new Error(
      'INVALID_MARK_IDENTITY: expected layer, level and raw int32 words'
    );
  }
  if (high === -2147483648 && low === 0) {
    throw new Error('INVALID_MARK_IDENTITY: null row id');
  }
  const numeric = high * 4294967296 + (low < 0 ? low + 4294967296 : low);
  const rowId = Number.isSafeInteger(numeric) ? numeric : joinInt64(high, low);
  return `${layer}/${lod}/${rowId}`;
}

/** Complete validated indexes ready to install into a previously unused arena. */
export interface InitialSnapshot {
  slots: Map<string, number>;
  rowKeys: Map<number, string>;
  physicalKeys: number[];
  slotGroups: string[];
  members: Map<string, Set<number>>;
}

/** Build final indexes directly, without replacement diff sets or per-row dirty tracking. */
export function indexInitialSnapshot(batch: RowBatch): InitialSnapshot {
  const slots = new Map<string, number>();
  const rowKeys = new Map<number, string>();
  const physicalKeys = Array.from(batch.rowKeys);
  const slotGroups: string[] = [];
  const members = new Map<string, Set<number>>();
  const layers = column(batch, 'Layer');
  const levels = column(batch, 'Lod');
  const groups = column(batch, 'GroupId');
  let group = '';
  for (let slot = 0; slot < physicalKeys.length; slot += 1) {
    const id = identity(batch, slot);
    if (slots.has(id)) throw new Error(`DUPLICATE_MARK_IDENTITY: ${id}`);
    slots.set(id, slot);
    rowKeys.set(physicalKeys[slot], id);
    if (
      slot === 0 ||
      layers[slot] !== layers[slot - 1] ||
      levels[slot] !== levels[slot - 1] ||
      groups[slot] !== groups[slot - 1]
    ) {
      group = `${layers[slot]}/${levels[slot]}/${groups[slot]}`;
    }
    let groupMembers = members.get(group);
    if (groupMembers === undefined) {
      groupMembers = new Set();
      members.set(group, groupMembers);
    }
    groupMembers.add(slot);
    slotGroups.push(group);
  }
  return { slots, rowKeys, physicalKeys, slotGroups, members };
}
