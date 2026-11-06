import type { dh } from '@deephaven/jsapi-types';
import golden from '../../../../test/golden/line.json';
import type { Spec } from '../spec/sonar-spec';
import type {
  DeltaSource,
  RowBatch,
  TableUpdate,
  ColumnData,
} from '../transport/DeltaSource';
import type {
  JsApiEvents,
  TableHandle,
  SubscriptionHandle,
} from '../transport/jsapi/JsApiEvents';
import { validateSpec } from '../spec/validateSpec';

export const api: JsApiEvents = {
  Table: {
    EVENT_UPDATED: 'updated',
    EVENT_DISCONNECT: 'disconnect',
    EVENT_REQUEST_FAILED: 'requestfailed',
  },
  Widget: { EVENT_MESSAGE: 'message', EVENT_CLOSE: 'close' },
};

/** Reuse the real Python constructor's golden spec in JS contract tests. */
export function spec(): Spec {
  return validateSpec(JSON.parse(JSON.stringify(golden.spec)));
}

interface Mark {
  id: bigint;
  key?: number;
  layer?: number;
  lod?: number;
  group?: bigint;
  y?: number;
  x?: bigint;
}

/** Encode semantic marks in exactly the Python producer's transport columns. */
export function marks(values: readonly Mark[]): RowBatch {
  return {
    rowKeys: Float64Array.from(values, (value, i) => value.key ?? i),
    columns: new Map<string, ColumnData>([
      ['Layer', Int32Array.from(values, value => value.layer ?? 0)],
      ['Lod', Int32Array.from(values, value => value.lod ?? 0)],
      [
        'GroupId',
        BigInt64Array.from(values, value => value.group ?? BigInt(7)),
      ],
      [
        'RowIdHi',
        Int32Array.from(values, value =>
          Number(BigInt.asIntN(32, value.id >> BigInt(32)))
        ),
      ],
      [
        'RowIdLo',
        Int32Array.from(values, value => Number(BigInt.asIntN(32, value.id))),
      ],
      [
        'I0Hi',
        Int32Array.from(values, value =>
          Number(BigInt.asIntN(32, (value.x ?? value.id) >> BigInt(32)))
        ),
      ],
      [
        'I0Lo',
        Int32Array.from(values, value =>
          Number(BigInt.asIntN(32, value.x ?? value.id))
        ),
      ],
      ['F0', Float64Array.from(values, value => value.y ?? 1)],
    ]),
  };
}

interface Key {
  id: bigint;
  row?: number;
  layer?: number;
  kind?: number;
  axis?: string;
  key?: string;
  label?: string;
  order?: bigint;
}

/** Encode group/category dictionaries with shared typed hashes and display metadata. */
export function keys(values: readonly Key[]): RowBatch {
  return {
    rowKeys: Float64Array.from(values, (value, i) => value.row ?? i),
    columns: new Map<string, ColumnData>([
      ['Kind', Int32Array.from(values, value => value.kind ?? 0)],
      ['Layer', Int32Array.from(values, value => value.layer ?? 0)],
      ['Axis', values.map(value => value.axis ?? '')],
      ['Id', BigInt64Array.from(values, value => value.id)],
      ['Key', values.map(value => value.key ?? `string:V1:${value.id};`)],
      ['Label', values.map(value => value.label ?? String(value.id))],
      ['Order', BigInt64Array.from(values, value => value.order ?? BigInt(0))],
      ['B0', values.map(value => value.label ?? null)],
    ]),
  };
}

/** Build a numeric delta with complete empty schemas for untouched ranges. */
export function delta(
  added = marks([]),
  modified = marks([]),
  removed: number[] = []
): TableUpdate {
  return {
    type: 'delta',
    added,
    modified,
    removed: Float64Array.from(removed),
  };
}

/** A controllable transport seam for model lifecycle and snapshot-swap tests. */
export class ManualSource implements DeltaSource {
  closed = false;

  onUpdate?: (update: TableUpdate) => void;

  onError?: (error: Error) => void;

  /** Retain callbacks exactly as a real source does until it closes. */
  start(
    onUpdate: (update: TableUpdate) => void,
    onError: (error: Error) => void
  ): void {
    this.onUpdate = onUpdate;
    this.onError = onError;
  }

  /** Deliver an update only while this test transport is live. */
  emit(update: TableUpdate): void {
    if (!this.closed) this.onUpdate?.(update);
  }

  /** Record release without imposing ownership on the borrowed table. */
  close(): void {
    this.closed = true;
  }
}

/** Implement the JS API's non-iterable RangeSet contract for adapter tests. */
export function range(values: readonly number[]): dh.RangeSet {
  const sorted = [...values].sort((a, b) => a - b);
  return {
    size: values.length,
    iterator: () => {
      let position = 0;
      return {
        hasNext: () => position < values.length,
        next: () => {
          if (position >= values.length) throw new Error('Iterator exhausted');
          const value = sorted[position];
          position += 1;
          return {
            // Mirrors the current JS API: done means more values remain, not exhaustion.
            done: position < values.length,
            value: {
              toString: () => String(value),
              valueOf: () => String(value),
              asNumber: () => value,
            },
          };
        },
      };
    },
  };
}

/** Build a spyable column-major JS API event without using its expensive rows accessor. */
export function tableData(
  batch: RowBatch,
  added?: number[],
  modified: number[] = [],
  removed: number[] = []
): dh.SubscriptionTableData {
  const columns = [...batch.columns].map(([name, values]) => {
    let type = 'java.lang.String';
    if (values instanceof BigInt64Array) type = 'long';
    else if (values instanceof Int32Array) type = 'int';
    else if (values instanceof Float64Array) type = 'double';
    return { name, type } as dh.Column;
  });
  const positions = new Map(Array.from(batch.rowKeys, (key, i) => [key, i]));
  return {
    columns,
    rows: [],
    fullIndex: range([...batch.rowKeys]),
    added: range(added ?? [...batch.rowKeys]),
    modified: range(modified),
    removed: range(removed),
    get: jest.fn(),
    getFormat: jest.fn(),
    getData: jest.fn((key: dh.LongWrapper | number, definition: dh.Column) => {
      const position = positions.get(Number(String(key)));
      const values = batch.columns.get(definition.name);
      if (position === undefined || values === undefined) {
        throw new Error('Invalid test cell');
      }
      const value = values[position];
      return typeof value === 'bigint'
        ? { toString: () => String(value) }
        : value;
    }),
  };
}

/** Provide the same add/remove listener contract as JS API tables and widgets. */
export class Events {
  private listeners = new Map<string, Set<(detail: unknown) => void>>();

  /** Register a callback and return its exact cleanup function. */
  addEventListener<T>(
    name: string,
    callback: (event: dh.Event<T>) => void
  ): () => void {
    const listeners = this.listeners.get(name) ?? new Set();
    const invoke = (detail: unknown): void =>
      callback({ detail } as dh.Event<T>);
    listeners.add(invoke);
    this.listeners.set(name, listeners);
    return () => listeners.delete(invoke);
  }

  /** Emit a test event to currently registered callbacks only. */
  emit(name: string, detail: unknown): void {
    this.listeners.get(name)?.forEach(listener => listener(detail));
  }

  /** Count retained callbacks to prove teardown removes listeners. */
  get listenerCount(): number {
    return [...this.listeners.values()].reduce(
      (sum, listeners) => sum + listeners.size,
      0
    );
  }
}

/** Build a table/subscription pair whose updates are driven by the test. */
export function mockTable(batch = marks([])): {
  table: TableHandle;
  subscription: SubscriptionHandle;
  events: Events;
  tableEvents: Events;
} {
  const events = new Events();
  const tableEvents = new Events();
  const subscription: SubscriptionHandle = {
    close: jest.fn(),
    addEventListener: events.addEventListener.bind(events),
  };
  const table: TableHandle = {
    columns: tableData(batch).columns,
    subscribe: jest.fn(() => subscription),
    close: jest.fn(),
    addEventListener: tableEvents.addEventListener.bind(tableEvents),
  };
  return { table, subscription, events, tableEvents };
}
