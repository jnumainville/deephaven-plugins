/** Column-major transport values; int64 columns never pass through doubles. */
export type ColumnData =
  | Int32Array
  | Float64Array
  | BigInt64Array
  | readonly (string | null)[];

/** Physical row keys locate changes; semantic mark identities live in columns. */
export interface RowBatch {
  readonly rowKeys: Float64Array;
  readonly columns: ReadonlyMap<string, ColumnData>;
}

/** Surviving rows move simultaneously between removals and post-shift changes. */
export interface RowKeyShifts {
  readonly previous: Float64Array;
  readonly current: Float64Array;
}

/** A complete initial/replacement snapshot or an incremental engine update. */
export type TableUpdate =
  | { readonly type: 'snapshot'; readonly rows: RowBatch }
  | {
      readonly type: 'delta';
      readonly added: RowBatch;
      readonly modified: RowBatch;
      readonly removed: Float64Array;
      readonly shifted?: RowKeyShifts;
    };

/** A transport-independent subscription, suitable for JS API or future Flight. */
export interface DeltaSource {
  /** Begin delivering ordered updates and explicit failures to one consumer. */
  start: (
    onUpdate: (update: TableUpdate) => void,
    onError: (error: Error) => void
  ) => void;
  /** Idempotently stop delivery and release only this subscription's resources. */
  close: () => void;
}

/** Require a named typed column rather than silently accepting missing data. */
export function column(batch: RowBatch, name: string): ColumnData {
  const values = batch.columns.get(name);
  if (values === undefined) {
    throw new Error(`INVALID_TABLE_SCHEMA: missing ${name}`);
  }
  return values;
}

/** Validate column lengths and physical keys before changing model state. */
export function validateBatch(batch: RowBatch): void {
  for (const [name, values] of batch.columns) {
    if (values.length !== batch.rowKeys.length) {
      throw new Error(`INVALID_BATCH: ${name} length does not match row keys`);
    }
  }
  let seen: Set<number> | undefined;
  let previous = -Infinity;
  for (let i = 0; i < batch.rowKeys.length; i += 1) {
    const key = batch.rowKeys[i];
    if (seen === undefined && key <= previous) {
      seen = new Set(batch.rowKeys.subarray(0, i));
    }
    if (!Number.isSafeInteger(key) || seen?.has(key) === true) {
      throw new Error(`INVALID_BATCH: unsafe or duplicate row key ${key}`);
    }
    seen?.add(key);
    previous = key;
  }
}
