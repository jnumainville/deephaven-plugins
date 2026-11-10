import { getOrThrow } from '@deephaven/utils';
import {
  column,
  validateBatch,
  type RowBatch,
  type TableUpdate,
} from '../transport/DeltaSource';
import { remapRows } from './remapRows';
import { sourceSummary, type SourceSummary } from './LodMetadata';

/** One active group/category descriptor; raw encoded keys retain typed values. */
export interface KeyEntry {
  readonly kind: number;
  readonly layer: number;
  readonly axis: string;
  readonly id: bigint;
  readonly key: string;
  readonly label: string;
  readonly order: bigint;
  readonly by: readonly (string | null)[];
  readonly styles: Readonly<Record<string, string | number>>;
  readonly stats?: Readonly<Record<string, string>>;
  readonly source?: SourceSummary;
}

/** Decode a dictionary row, rejecting invalid metadata rather than hiding it. */
function entry(batch: RowBatch, index: number): KeyEntry {
  const kind = column(batch, 'Kind')[index];
  const layer = column(batch, 'Layer')[index];
  const axis = column(batch, 'Axis')[index];
  const id = column(batch, 'Id')[index];
  const key = column(batch, 'Key')[index];
  const label = column(batch, 'Label')[index];
  const order = column(batch, 'Order')[index];
  if (
    (kind !== 0 && kind !== 1 && kind !== 2 && kind !== 3) ||
    typeof layer !== 'number' ||
    layer < 0 ||
    typeof axis !== 'string' ||
    typeof id !== 'bigint' ||
    id === BigInt('-9223372036854775808') ||
    typeof key !== 'string' ||
    typeof label !== 'string' ||
    typeof order !== 'bigint'
  ) {
    throw new Error('INVALID_KEY_ROW: malformed group or category descriptor');
  }
  const by: (string | null)[] = [];
  for (let i = 0; batch.columns.has(`B${i}`); i += 1) {
    const value = column(batch, `B${i}`)[index];
    if (value !== null && typeof value !== 'string') {
      throw new Error(
        'INVALID_KEY_ROW: by display values must be strings or null'
      );
    }
    by.push(value);
  }
  const styles: Record<string, string | number> = {};
  for (const [name, values] of [...batch.columns].filter(([columnName]) =>
    columnName.startsWith('Style_')
  )) {
    const value = values[index];
    if (
      value !== null &&
      !(typeof value === 'number' && !Number.isFinite(value))
    ) {
      if (typeof value !== 'string' && typeof value !== 'number') {
        throw new Error('INVALID_KEY_ROW: invalid group style');
      }
      styles[name.slice(6)] = value;
    }
  }
  const stats: Record<string, string> = {};
  for (const [name, values] of [...batch.columns].filter(([keyName]) =>
    keyName.startsWith('Stat_')
  )) {
    const value = values[index];
    if (value !== null) {
      if (typeof value !== 'string') {
        throw new Error('INVALID_KEY_ROW: invalid statistic');
      }
      stats[name.slice(5)] = value;
    }
  }
  return {
    kind,
    layer,
    axis,
    id,
    key,
    label,
    order,
    by,
    styles,
    stats,
    ...(kind === 3 ? { source: sourceSummary(label) } : {}),
  };
}

/** Address one layer/axis descriptor independently of physical dictionary row keys. */
function identity(value: KeyEntry): string {
  return `${value.kind}/${value.layer}/${JSON.stringify(value.axis)}/${
    value.id
  }`;
}

/** Maintain constant-time descriptor lookups and stable, cross-layer palette slots. */
export class KeyIndex {
  revision = 0;

  categoryRevision = 0;

  calendarRevision = 0;

  private readonly rows = new Map<number, KeyEntry>();

  private readonly entries = new Map<string, Map<number, KeyEntry>>();

  private readonly encoded = new Map<bigint, string>();

  private readonly palettes = new Map<bigint, number>();

  private readonly categories = new Map<string, Map<bigint, number>>();

  private readonly summaries = new Map<number, SourceSummary>();

  /** Read live whole-source bounds in constant time, independently of visible marks. */
  source(layer: number): SourceSummary | undefined {
    return this.summaries.get(layer);
  }

  /** Count active dictionary rows, not historical palette assignments. */
  get size(): number {
    return this.rows.size;
  }

  /** Look up an active trace descriptor in constant time. */
  group(layer: number, id: bigint): KeyEntry | undefined {
    return this.entries.get(`0/${layer}/""/${id}`)?.values().next().value;
  }

  /** List source groups even when a filtered marks view contains none of their rows. */
  groupEntries(layer: number): readonly KeyEntry[] {
    const groups: KeyEntry[] = [];
    for (const owners of this.entries.values()) {
      const { value } = owners.values().next();
      if (value?.kind === 0 && value.layer === layer) groups.push(value);
    }
    return groups;
  }

  /** Look up an active category descriptor on a particular named axis. */
  category(layer: number, axis: string, id: bigint): KeyEntry | undefined {
    return this.entries
      .get(`1/${layer}/${JSON.stringify(axis)}/${id}`)
      ?.values()
      .next().value;
  }

  /** Keep a group's palette assignment through removal, filtering, and reappearance. */
  paletteSlot(id: bigint): number | undefined {
    return this.palettes.get(id);
  }

  /** Keep dense category addresses stable while display order changes independently. */
  categorySlot(layer: number, axis: string, id: bigint): number | undefined {
    return this.categories.get(`${layer}/${JSON.stringify(axis)}`)?.get(id);
  }

  /** List unique active categories in display order, independent of stable slots. */
  categoryEntries(layer: number, axis: string): readonly KeyEntry[] {
    const values: KeyEntry[] = [];
    for (const owners of this.entries.values()) {
      const { value } = owners.values().next();
      if (value?.kind === 1 && value.layer === layer && value.axis === axis) {
        values.push(value);
      }
    }
    return values.sort((a, b) => {
      if (a.order !== b.order) return a.order < b.order ? -1 : 1;
      return a.id < b.id ? -1 : Number(a.id !== b.id);
    });
  }

  /** List immutable core session breakpoints for a layer's named time axis. */
  calendarEntries(layer: number, axis: string): readonly KeyEntry[] {
    const values: KeyEntry[] = [];
    for (const owners of this.entries.values()) {
      const { value } = owners.values().next();
      if (value?.kind === 2 && value.layer === layer && value.axis === axis) {
        values.push(value);
      }
    }
    return values;
  }

  /** Apply only changed dictionary rows while retaining historical slot assignments. */
  apply(update: TableUpdate): void {
    const batches =
      update.type === 'snapshot'
        ? [update.rows]
        : [update.added, update.modified];
    const incoming = new Map<number, KeyEntry>();
    const hashes = new Map<bigint, string>();
    for (const batch of batches) {
      validateBatch(batch);
      for (let i = 0; i < batch.rowKeys.length; i += 1) {
        const value = entry(batch, i);
        const previous = hashes.get(value.id) ?? this.encoded.get(value.id);
        if (previous !== undefined && previous !== value.key) {
          throw new Error(`GROUP_HASH_COLLISION: ${value.id}`);
        }
        hashes.set(value.id, value.key);
        incoming.set(batch.rowKeys[i], value);
      }
    }
    const removed =
      update.type === 'snapshot' ? [...this.rows.keys()] : update.removed;
    const categoriesChanged =
      [...incoming.values()].some(value => value.kind === 1) ||
      [...removed].some(key => this.rows.get(key)?.kind === 1);
    const calendarsChanged =
      [...incoming.values()].some(value => value.kind === 2) ||
      [...removed].some(key => this.rows.get(key)?.kind === 2);
    for (const key of removed) this.remove(key);
    if (update.type === 'delta' && update.shifted !== undefined) {
      for (const key of update.shifted.previous) {
        const value = this.rows.get(key);
        if (value !== undefined) {
          getOrThrow(this.entries, identity(value)).delete(key);
        }
      }
      for (const [key, value] of remapRows(this.rows, update.shifted)) {
        getOrThrow(this.entries, identity(value)).set(key, value);
      }
    }
    for (const [key, value] of incoming) {
      this.remove(key);
      this.encoded.set(value.id, value.key);
      if (value.kind === 0 && !this.palettes.has(value.id)) {
        this.palettes.set(value.id, this.palettes.size);
      }
      if (value.kind === 1) {
        const axis = `${value.layer}/${JSON.stringify(value.axis)}`;
        let slots = this.categories.get(axis);
        if (slots === undefined) {
          slots = new Map();
          this.categories.set(axis, slots);
        }
        if (!slots.has(value.id)) slots.set(value.id, slots.size);
      }
      const id = identity(value);
      let owners = this.entries.get(id);
      if (owners === undefined) {
        owners = new Map();
        this.entries.set(id, owners);
      }
      owners.set(key, value);
      this.rows.set(key, value);
      if (value.source !== undefined) {
        this.summaries.set(value.layer, value.source);
      }
    }
    if (
      update.type === 'snapshot' ||
      update.added.rowKeys.length > 0 ||
      update.modified.rowKeys.length > 0 ||
      update.removed.length > 0
    ) {
      this.revision += 1;
    }
    if (categoriesChanged) this.categoryRevision += 1;
    if (calendarsChanged) this.calendarRevision += 1;
  }

  /** Remove one physical owner without dropping another copy of the same descriptor. */
  private remove(key: number): void {
    const value = this.rows.get(key);
    if (value === undefined) return;
    const id = identity(value);
    const owners = getOrThrow(this.entries, id);
    owners.delete(key);
    if (owners.size === 0) this.entries.delete(id);
    this.rows.delete(key);
    if (value.kind === 3) this.summaries.delete(value.layer);
  }
}
