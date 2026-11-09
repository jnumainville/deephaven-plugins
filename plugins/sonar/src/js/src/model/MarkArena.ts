import { getOrThrow } from '@deephaven/utils';
import type { Spec } from '../spec/sonar-spec';
import {
  column,
  validateBatch,
  type RowBatch,
  type TableUpdate,
} from '../transport/DeltaSource';
import { identity, indexInitialSnapshot } from './InitialSnapshot';
import { remapRows } from './remapRows';
import { SlotChanges } from './SlotChanges';

export type NumericColumn = Int32Array | Float64Array | BigInt64Array;
type NumericArray =
  | Int32ArrayConstructor
  | Float64ArrayConstructor
  | BigInt64ArrayConstructor;

/** Half-open slot range ready for a contiguous GPU buffer write. */
export interface SlotRange {
  readonly start: number;
  readonly end: number;
}

/** Renderer work since the last drain; buffer growth requires a full rebind. */
export interface ArenaChanges {
  readonly resized: boolean;
  readonly columns: ReadonlyMap<string, readonly SlotRange[]>;
  readonly active: readonly SlotRange[];
  readonly groups: ReadonlySet<string>;
}

/** Copy one typed column into assigned slots and record only changed values. */
function copyColumn<T extends number | bigint>(
  target: { [slot: number]: T },
  source: ArrayLike<T>,
  slots: readonly number[],
  added: Uint8Array,
  dirty: SlotChanges
): void {
  for (let i = 0; i < slots.length; i += 1) {
    const slot = slots[i];
    if (added[i] !== 0 || !Object.is(target[slot], source[i])) {
      // eslint-disable-next-line no-param-reassign -- Arena buffers are intentionally updated in place.
      target[slot] = source[i];
      dirty.add(slot);
    }
  }
}

/** Store stable reusable row slots and column-major payloads without DOM or GPU state. */
export class MarkArena {
  revision = 0;

  readonly columns = new Map<string, NumericColumn>();

  active = new Uint8Array(0);

  private readonly arrayTypes = new Map<string, NumericArray>([
    ['Layer', Int32Array],
    ['Lod', Int32Array],
    ['GroupId', BigInt64Array],
    ['RowIdHi', Int32Array],
    ['RowIdLo', Int32Array],
  ]);

  private slots = new Map<string, number>();

  private rowKeys = new Map<number, string>();

  private physicalKeys: number[] = [];

  private slotGroups: string[] = [];

  private members = new Map<string, Set<number>>();

  private readonly free: number[] = [];

  private nextSlot = 0;

  private readonly dirty = new Map<string, SlotChanges>();

  private readonly activeDirty = new SlotChanges();

  private readonly groupDirty = new Set<string>();

  private resized = false;

  private readonly layers: ReadonlySet<number>;

  private readonly levels: ReadonlySet<number>;

  /** Allocate typed column descriptors from the versioned spec, not mark kinds. */
  constructor(spec: Spec) {
    this.layers = new Set(spec.layers.map(layer => layer.id));
    this.levels = new Set(spec.levels);
    for (const layer of spec.layers) {
      for (const channel of Object.values(layer.channels)) {
        if (channel.type === 'i64') {
          this.arrayTypes.set(`${channel.slot}Hi`, Int32Array);
          this.arrayTypes.set(`${channel.slot}Lo`, Int32Array);
        } else {
          this.arrayTypes.set(
            channel.slot,
            channel.type === 'f64' ? Float64Array : BigInt64Array
          );
        }
      }
    }
    for (const [name, ArrayType] of this.arrayTypes) {
      this.columns.set(name, new ArrayType(0));
      this.dirty.set(name, new SlotChanges());
    }
  }

  /** Number of currently visible rows, excluding tombstones and spare capacity. */
  get size(): number {
    return this.slots.size;
  }

  /** Look up a semantic row's stable slot, suitable for selection and hover handles. */
  getSlot(layer: number, rowId: bigint, lod = 0): number | undefined {
    return this.slots.get(`${layer}/${lod}/${rowId}`);
  }

  /** Return one group's slots in source-table order, not allocation order. */
  groupSlots(layer: number, groupId: bigint, lod = 0): readonly number[] {
    return [...(this.members.get(`${layer}/${lod}/${groupId}`) ?? [])].sort(
      (a, b) => this.physicalKeys[a] - this.physicalKeys[b]
    );
  }

  /** Enumerate current group addresses without scanning every mark slot. */
  groupIds(): IterableIterator<string> {
    return this.members.keys();
  }

  /** Apply deltas or diff a replacement snapshot, retaining unchanged identities. */
  apply(update: TableUpdate): void {
    if (update.type === 'snapshot' && this.revision === 0) {
      this.initialize(update.rows);
      this.revision += 1;
      return;
    }
    const batches =
      update.type === 'snapshot'
        ? [update.rows]
        : [update.added, update.modified];
    const incoming = new Set<string>();
    const incomingKeys = new Set<number>();
    const prepared: { batch: RowBatch; identities: string[] }[] = [];
    for (const batch of batches) {
      this.validate(batch);
      const identities: string[] = [];
      for (let i = 0; i < batch.rowKeys.length; i += 1) {
        const id = identity(batch, i);
        if (incoming.has(id)) throw new Error(`DUPLICATE_MARK_IDENTITY: ${id}`);
        if (incomingKeys.has(batch.rowKeys[i])) {
          throw new Error(
            `INVALID_BATCH: duplicate row key ${batch.rowKeys[i]}`
          );
        }
        incoming.add(id);
        incomingKeys.add(batch.rowKeys[i]);
        identities.push(id);
      }
      prepared.push({ batch, identities });
    }
    const retired = new Set<string>();
    if (update.type === 'snapshot') {
      for (const id of this.slots.keys()) {
        if (!incoming.has(id)) retired.add(id);
      }
    } else {
      for (const key of update.removed) {
        const id = this.rowKeys.get(key);
        if (id === undefined) throw new Error(`UNKNOWN_REMOVED_ROW: ${key}`);
        retired.add(id);
      }
      for (const key of update.removed) this.rowKeys.delete(key);
      for (const [key, id] of remapRows(this.rowKeys, update.shifted)) {
        const slot = getOrThrow(this.slots, id);
        this.physicalKeys[slot] = key;
        this.groupDirty.add(this.slotGroups[slot]);
      }
      for (const batch of batches) {
        for (const key of batch.rowKeys) {
          const previous = this.rowKeys.get(key);
          if (previous !== undefined) retired.add(previous);
        }
      }
      for (const id of incoming) {
        if (this.slots.has(id) && !retired.has(id)) {
          throw new Error(`DUPLICATE_MARK_IDENTITY: ${id}`);
        }
      }
    }
    if (update.type === 'snapshot') {
      this.rowKeys = new Map();
    } else {
      for (const key of incomingKeys) this.rowKeys.delete(key);
    }
    for (const id of retired) {
      if (!incoming.has(id)) this.remove(id);
    }
    let additions = 0;
    for (const id of incoming) {
      if (!this.slots.has(id)) additions += 1;
    }
    this.grow(this.nextSlot + Math.max(0, additions - this.free.length));
    for (const { batch, identities } of prepared) {
      this.upsertBatch(batch, identities);
    }
    this.revision += 1;
  }

  /** Drain exact changed ranges; unchanged snapshot rows produce no channel writes. */
  takeChanges(): ArenaChanges {
    const columns = new Map<string, readonly SlotRange[]>();
    for (const [name, slots] of this.dirty) {
      const dirty = slots.take();
      if (dirty.length > 0) columns.set(name, dirty);
    }
    const result = {
      resized: this.resized,
      columns,
      active: this.activeDirty.take(),
      groups: new Set(this.groupDirty),
    };
    this.resized = false;
    this.groupDirty.clear();
    return result;
  }

  /** Require complete typed mark rows before any state is changed. */
  private validate(batch: RowBatch): void {
    validateBatch(batch);
    for (const [name, ArrayType] of this.arrayTypes) {
      if (!(column(batch, name) instanceof ArrayType)) {
        throw new Error(`INVALID_TABLE_SCHEMA: wrong array type for ${name}`);
      }
    }
    const layers = column(batch, 'Layer');
    const levels = column(batch, 'Lod');
    for (let i = 0; i < batch.rowKeys.length; i += 1) {
      if (
        !this.layers.has(Number(layers[i])) ||
        !this.levels.has(Number(levels[i]))
      ) {
        throw new Error('INVALID_MARK_IDENTITY: undeclared layer or LOD level');
      }
    }
  }

  /** Seed a fresh arena in contiguous slot order; later snapshots still reconcile identities. */
  private initialize(batch: RowBatch): void {
    this.validate(batch);
    const indexes = indexInitialSnapshot(batch);
    const count = batch.rowKeys.length;
    this.grow(count);
    for (const [name, target] of this.columns) {
      const source = column(batch, name);
      if (target instanceof BigInt64Array && source instanceof BigInt64Array) {
        target.set(source);
      } else if (
        !(target instanceof BigInt64Array) &&
        (source instanceof Int32Array || source instanceof Float64Array)
      ) {
        target.set(source);
      } else {
        throw new Error(`INVALID_TABLE_SCHEMA: incompatible ${name} array`);
      }
      getOrThrow(this.dirty, name).addRange(0, count);
    }
    this.slots = indexes.slots;
    this.rowKeys = indexes.rowKeys;
    this.physicalKeys = indexes.physicalKeys;
    this.slotGroups = indexes.slotGroups;
    this.members = indexes.members;
    this.nextSlot = count;
    this.active.fill(1, 0, count);
    this.activeDirty.addRange(0, count);
    for (const group of this.members.keys()) this.groupDirty.add(group);
  }

  /** Double capacity when needed, retaining all existing slot addresses. */
  private grow(required: number): void {
    if (required <= this.active.length) return;
    let capacity = Math.max(16, this.active.length);
    while (capacity < required) capacity *= 2;
    for (const [name, ArrayType] of this.arrayTypes) {
      const previous = getOrThrow(this.columns, name);
      const next = new ArrayType(capacity);
      if (next instanceof BigInt64Array && previous instanceof BigInt64Array) {
        next.set(previous);
      } else if (
        !(next instanceof BigInt64Array) &&
        !(previous instanceof BigInt64Array)
      ) {
        next.set(previous);
      }
      this.columns.set(name, next);
    }
    const active = new Uint8Array(capacity);
    active.set(this.active);
    this.active = active;
    this.resized = true;
  }

  /** Retire a row and recycle its address without compacting other slots. */
  private remove(id: string): void {
    const slot = getOrThrow(this.slots, id);
    const group = this.slotGroups[slot];
    const members = getOrThrow(this.members, group);
    members.delete(slot);
    if (members.size === 0) this.members.delete(group);
    this.groupDirty.add(group);
    this.slots.delete(id);
    this.active[slot] = 0;
    this.activeDirty.add(slot);
    this.free.push(slot);
  }

  /** Assign stable addresses, copy columns contiguously, then update group membership. */
  private upsertBatch(batch: RowBatch, identities: readonly string[]): void {
    const slots: number[] = [];
    const added = new Uint8Array(identities.length);
    for (let i = 0; i < identities.length; i += 1) {
      const id = identities[i];
      const previous = this.slots.get(id);
      let slot = previous ?? this.free.pop();
      if (slot === undefined) {
        slot = this.nextSlot;
        this.nextSlot += 1;
      }
      if (previous === undefined) {
        added[i] = 1;
        this.slots.set(id, slot);
        this.active[slot] = 1;
        this.activeDirty.add(slot);
      }
      slots.push(slot);
    }
    const contiguous =
      slots.length > 0 &&
      slots.every((slot, i) => added[i] !== 0 && slot === slots[0] + i);
    for (const [name, target] of this.columns) {
      const source = column(batch, name);
      const dirty = getOrThrow(this.dirty, name);
      if (target instanceof BigInt64Array && source instanceof BigInt64Array) {
        if (contiguous) {
          target.set(source, slots[0]);
          dirty.addRange(slots[0], slots[0] + slots.length);
        } else copyColumn(target, source, slots, added, dirty);
      } else if (
        !(target instanceof BigInt64Array) &&
        (source instanceof Int32Array || source instanceof Float64Array)
      ) {
        if (contiguous) {
          target.set(source, slots[0]);
          dirty.addRange(slots[0], slots[0] + slots.length);
        } else copyColumn(target, source, slots, added, dirty);
      } else {
        throw new Error(`INVALID_TABLE_SCHEMA: incompatible ${name} array`);
      }
    }
    const layers = column(batch, 'Layer');
    const levels = column(batch, 'Lod');
    const groups = column(batch, 'GroupId');
    for (let i = 0; i < slots.length; i += 1) {
      const slot = slots[i];
      const group = `${layers[i]}/${levels[i]}/${groups[i]}`;
      const oldGroup = added[i] !== 0 ? undefined : this.slotGroups[slot];
      if (oldGroup !== group) {
        if (oldGroup !== undefined) {
          const members = getOrThrow(this.members, oldGroup);
          members.delete(slot);
          if (members.size === 0) this.members.delete(oldGroup);
          this.groupDirty.add(oldGroup);
        }
        let members = this.members.get(group);
        if (members === undefined) {
          members = new Set();
          this.members.set(group, members);
        }
        members.add(slot);
        this.groupDirty.add(group);
      } else if (this.physicalKeys[slot] !== batch.rowKeys[i]) {
        this.groupDirty.add(group);
      }
      this.slotGroups[slot] = group;
      this.physicalKeys[slot] = batch.rowKeys[i];
      this.rowKeys.set(batch.rowKeys[i], identities[i]);
    }
  }
}
