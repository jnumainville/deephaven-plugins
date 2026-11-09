import type { dh } from '@deephaven/jsapi-types';
import { readLong, readRowKey } from '../../model/int64';
import { reconcileRowKeys } from './reconcileRowKeys';
import type { PerformanceMonitor } from '../../model/PerformanceMonitor';
import type {
  JsApiEvents,
  TableHandle,
  SubscriptionHandle,
} from './JsApiEvents';
import type {
  ColumnData,
  DeltaSource,
  RowBatch,
  TableUpdate,
} from '../DeltaSource';

/** Read the public RangeSet API without relying on its nonstandard done flag. */
function readKeys(
  range: dh.RangeSet,
  nativeKeys?: dh.LongWrapper[]
): Float64Array {
  const indices = new Float64Array(range.size);
  let position = 0;
  const iterator = range.iterator();
  while (iterator.hasNext()) {
    if (position === indices.length) {
      throw new Error('INVALID_ROW_SET: iterator exceeds advertised size');
    }
    const key = iterator.next().value;
    indices[position] = readRowKey(key);
    nativeKeys?.push(key);
    position += 1;
  }
  if (position !== indices.length) {
    throw new Error('INVALID_ROW_SET: iterator does not match advertised size');
  }
  return indices;
}

/** Copy changed cells only; keep JS API objects out of the model and renderer. */
export function readBatch(
  data: dh.SubscriptionTableData,
  range: dh.RangeSet,
  monitor?: PerformanceMonitor,
  stage = 'snapshot'
): RowBatch {
  // Numeric getData arguments are int32, not arbitrary safe-integer row keys.
  const nativeKeys: dh.LongWrapper[] = [];
  const keysAt = monitor?.enabled === true ? performance.now() : 0;
  const rowKeys = readKeys(range, nativeKeys);
  monitor?.record(`${stage}_keys`, performance.now() - keysAt);
  return { rowKeys, columns: readColumns(data, nativeKeys, monitor, stage) };
}

/** Copy public cell values using native keys or immutable viewport positions. */
function readColumns(
  data: dh.TableData,
  indices: ArrayLike<number | dh.LongWrapper>,
  monitor?: PerformanceMonitor,
  stage = 'snapshot'
): Map<string, ColumnData> {
  const columns = new Map<string, ColumnData>();
  for (const definition of data.columns) {
    const columnAt = monitor?.enabled === true ? performance.now() : 0;
    const { name, type } = definition;
    let values: ColumnData;
    if (type === 'int') {
      values = Int32Array.from(
        indices,
        key => data.getData(key, definition) ?? -2147483648
      );
    } else if (type === 'double') {
      values = Float64Array.from(
        indices,
        key => data.getData(key, definition) ?? NaN
      );
    } else if (type === 'long') {
      values = BigInt64Array.from(indices, key =>
        readLong(data.getData(key, definition) ?? '-9223372036854775808')
      );
    } else if (type === 'java.lang.String') {
      values = Array.from(indices, key => {
        const value: unknown = data.getData(key, definition);
        if (value !== null && typeof value !== 'string') {
          throw new Error(`INVALID_TABLE_SCHEMA: ${name} is not a string`);
        }
        return value;
      });
    } else {
      throw new Error(`INVALID_TABLE_SCHEMA: unsupported ${name} type ${type}`);
    }
    columns.set(name, values);
    monitor?.record(`${stage}_column_${name}`, performance.now() - columnAt);
  }
  return columns;
}

/** Use positional storage only when the table is explicitly immutable. */
function supportsImmutableViewport(
  table: TableHandle
): table is TableHandle &
  Required<Pick<TableHandle, 'size' | 'createViewportSubscription'>> {
  return (
    table.isRefreshing === false &&
    typeof table.size === 'number' &&
    Number.isSafeInteger(table.size) &&
    table.size >= 0 &&
    table.size <= 2147483647 &&
    typeof table.createViewportSubscription === 'function'
  );
}

/** Adapt one full-table JS API subscription into the common delta contract. */
export class JsApiDeltaSource implements DeltaSource {
  private subscription?: SubscriptionHandle;

  private cleanup: (() => void)[] = [];

  private closed = false;

  private started = false;

  private initial = true;

  private rowKeys: Float64Array = new Float64Array(0);

  /** Borrow a table; closing the source does not close its owner's table. */
  constructor(
    private readonly api: JsApiEvents,
    private readonly table: TableHandle,
    private readonly monitor?: PerformanceMonitor,
    private readonly updateIntervalMs = 1000,
    private readonly name = 'table'
  ) {}

  /** Subscribe once, reporting disconnects and malformed updates explicitly. */
  start(
    onUpdate: (update: TableUpdate) => void,
    onError: (error: Error) => void
  ): void {
    if (this.closed || this.started) {
      throw new Error('SOURCE_LIFECYCLE: source already started or closed');
    }
    this.started = true;
    /** Retire the source before delivering one terminal failure to its owner. */
    const fail = (error: unknown): void => {
      if (this.closed) return;
      this.close();
      onError(error instanceof Error ? error : new Error(String(error)));
    };
    try {
      if (
        !Number.isSafeInteger(this.updateIntervalMs) ||
        this.updateIntervalMs <= 0
      ) {
        throw new Error(
          'INVALID_UPDATE_INTERVAL: expected positive integer milliseconds'
        );
      }
      this.monitor?.markStartup(`${this.name}_subscribe`);
      const immutable = supportsImmutableViewport(this.table)
        ? this.table
        : undefined;
      this.subscription =
        immutable === undefined
          ? this.table.subscribe(this.table.columns, this.updateIntervalMs)
          : immutable.createViewportSubscription({
              columns: immutable.columns,
              rows: { first: 0, last: Math.max(0, immutable.size - 1) },
              updateIntervalMs: this.updateIntervalMs,
            });
      this.cleanup.push(
        this.subscription.addEventListener<
          dh.SubscriptionTableData | dh.ViewportData
        >(this.api.Table.EVENT_UPDATED, ({ detail }) => {
          if (this.closed) return;
          try {
            const start =
              this.monitor?.enabled === true ? performance.now() : 0;
            if (this.initial) {
              this.initial = false;
              this.monitor?.markStartup(`${this.name}_snapshot_received`);
              let rows: RowBatch;
              if (immutable === undefined) {
                if (!('fullIndex' in detail)) {
                  throw new Error('INVALID_TABLE_DATA: missing full row set');
                }
                rows = readBatch(
                  detail,
                  detail.fullIndex,
                  this.monitor,
                  `${this.name}_snapshot`
                );
              } else {
                const rowKeys = Float64Array.from(
                  { length: immutable.size },
                  (_, index) => index
                );
                rows = {
                  rowKeys,
                  columns: readColumns(
                    detail,
                    rowKeys,
                    this.monitor,
                    `${this.name}_snapshot`
                  ),
                };
              }
              this.monitor?.markStartup(`${this.name}_snapshot_decoded`);
              this.rowKeys = rows.rowKeys;
              this.monitor?.record(
                'snapshot_decode',
                performance.now() - start
              );
              onUpdate({
                type: 'snapshot',
                rows,
              });
            } else {
              if (immutable !== undefined) return;
              if (!('fullIndex' in detail)) {
                throw new Error('INVALID_TABLE_DATA: missing full row set');
              }
              const added = readBatch(detail, detail.added);
              const modified = readBatch(detail, detail.modified);
              const removed = readKeys(detail.removed);
              const reconcileStart =
                this.monitor?.enabled === true ? performance.now() : 0;
              const current = readKeys(detail.fullIndex);
              const shifted = reconcileRowKeys(
                this.rowKeys,
                current,
                added.rowKeys,
                removed
              );
              this.rowKeys = current;
              this.monitor?.record(
                'reconcile',
                performance.now() - reconcileStart
              );
              this.monitor?.record(
                'transport_decode',
                performance.now() - start
              );
              onUpdate({
                type: 'delta',
                added,
                modified,
                removed,
                shifted: shifted.previous.length === 0 ? undefined : shifted,
              });
            }
          } catch (error) {
            fail(error);
          }
        }),
        this.table.addEventListener(this.api.Table.EVENT_DISCONNECT, () =>
          fail(
            new Error(
              'TABLE_DISCONNECTED: reopen the Sonar figure to reconnect'
            )
          )
        ),
        this.table.addEventListener(
          this.api.Table.EVENT_REQUEST_FAILED,
          event =>
            fail(new Error(`TABLE_REQUEST_FAILED: ${String(event.detail)}`))
        )
      );
    } catch (error) {
      fail(error);
    }
  }

  /** Remove listeners before releasing the subscription; safe to call twice. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.cleanup.forEach(remove => remove());
    this.cleanup = [];
    this.subscription?.close();
    this.subscription = undefined;
    this.rowKeys = new Float64Array(0);
  }
}
