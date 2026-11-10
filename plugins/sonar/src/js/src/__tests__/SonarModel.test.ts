/** @jest-environment node */
import type { dh } from '@deephaven/jsapi-types';
import { SonarModel } from '../model/SonarModel';
import type { TableHandle, WidgetHandle } from '../transport/jsapi/JsApiEvents';
import {
  api,
  Events,
  ManualSource,
  marks,
  keys,
  mockTable,
  spec,
} from './fixtures';

/** Create two borrowed tables, owned exports, and independently driven sources. */
function setup(): {
  model: SonarModel;
  widget: WidgetHandle;
  events: Events;
  exports: dh.WidgetExportedObject[];
  markSource: ManualSource;
  keySource: ManualSource;
  markTable: TableHandle;
  keyTable: TableHandle;
} {
  const { table: markTable } = mockTable();
  const { table: keyTable } = mockTable(keys([]));
  const exports = [markTable, keyTable].map(table => ({
    type: 'Table',
    fetch: jest.fn(async () => table),
    close: jest.fn(),
    reexport: jest.fn(),
  }));
  const events = new Events();
  const widget: WidgetHandle = {
    exportedObjects: exports,
    close: jest.fn(),
    getDataAsString: jest.fn(() =>
      JSON.stringify({
        type: 'FIGURE',
        spec: spec(),
        tables: { marks: 0, keys: 1 },
      })
    ),
    addEventListener: events.addEventListener.bind(events),
  };
  const markSource = new ManualSource();
  const keySource = new ManualSource();
  const model = new SonarModel(api, widget, table =>
    table === markTable ? markSource : keySource
  );
  return {
    model,
    widget,
    events,
    exports,
    markSource,
    keySource,
    markTable,
    keyTable,
  };
}

it.each([
  [false, undefined, 1000],
  [true, undefined, 100],
  [true, 250, 250],
] as const)(
  'uses the production subscription interval for LOD=%s, override=%s',
  async (lod, override, expected) => {
    const { widget, markTable, keyTable } = setup();
    const base = spec();
    const value = lod
      ? {
          ...base,
          levels: [0, 1],
          layers: base.layers.map(layer => ({
            ...layer,
            options: {
              ...layer.options,
              lod: { algorithm: 'm4', widths: ['1'], max_raw_rows: 5000 },
            },
            channels: {
              ...layer.channels,
              ...Object.fromEntries(
                ['start', 'end', 'count', 'min', 'max', 'first', 'last'].map(
                  (name, index) => [
                    `lod:${name}`,
                    {
                      ...(index < 3 ? layer.channels.x : layer.channels.y),
                      column: `__lod_${name}`,
                      slot: index < 3 ? `I${index + 1}` : `F${index - 2}`,
                    },
                  ]
                )
              ),
            },
          })),
        }
      : base;
    jest.mocked(widget.getDataAsString).mockReturnValue(
      JSON.stringify({
        type: 'FIGURE',
        spec: value,
        tables: { marks: 0, keys: 1 },
      })
    );
    const model = new SonarModel(api, widget, undefined, override);
    await model.start();
    expect(model.getState().status).not.toBe('error');
    for (const table of [markTable, keyTable]) {
      expect(table.subscribe).toHaveBeenCalledWith(table.columns, expected);
    }
    model.close();
  }
);

it('fetches exactly two exports once and becomes ready only after both snapshots', async () => {
  const { model, exports, markSource, keySource } = setup();
  model.performance.enabled = true;
  const listener = jest.fn();
  model.subscribe(listener);
  await model.start();
  expect(
    exports.map(value => jest.mocked(value.fetch).mock.calls.length)
  ).toEqual([1, 1]);
  markSource.emit({ type: 'snapshot', rows: marks([{ id: BigInt(1) }]) });
  expect(model.getState().status).toBe('loading');
  expect(model.performance.snapshot().startup_ms.model_ready).toBeUndefined();
  keySource.emit({ type: 'snapshot', rows: keys([{ id: BigInt(7) }]) });
  expect(model.getState()).toEqual({ status: 'ready', rows: 1, keys: 1 });
  expect(model.keys.group(0, BigInt(7))).toBeDefined();
  expect(listener).toHaveBeenLastCalledWith(model.getState());
  expect(model.performance.snapshot().startup_ms).toEqual({
    model_start: expect.any(Number),
    spec_ready: expect.any(Number),
    marks_fetched: expect.any(Number),
    keys_fetched: expect.any(Number),
    marks_snapshot_applied: expect.any(Number),
    keys_snapshot_applied: expect.any(Number),
    model_ready: expect.any(Number),
  });
  model.close();
});

it('closes subscriptions, fetched tables, widget, and listeners independently and once', async () => {
  const {
    model,
    widget,
    events,
    markSource,
    keySource,
    markTable,
    keyTable,
    exports,
  } = setup();
  await model.start();
  model.close();
  model.close();
  expect(model.getState().status).toBe('closed');
  expect(markSource.closed && keySource.closed).toBe(true);
  expect(markTable.close).toHaveBeenCalledTimes(1);
  expect(keyTable.close).toHaveBeenCalledTimes(1);
  expect(widget.close).toHaveBeenCalledTimes(1);
  exports.forEach(value => expect(value.close).not.toHaveBeenCalled());
  expect(events.listenerCount).toBe(0);
});

it('diffs a filter replacement and retains the old source until the first new snapshot', async () => {
  const { model, markSource, keySource } = setup();
  await model.start();
  markSource.emit({
    type: 'snapshot',
    rows: marks([{ id: BigInt(1) }, { id: BigInt(2) }]),
  });
  keySource.emit({ type: 'snapshot', rows: keys([]) });
  const slot = model.arena?.getSlot(0, BigInt(2));
  model.arena?.takeChanges();
  const replacement = new ManualSource();
  const swapped = model.replaceMarks(replacement);
  expect(markSource.closed).toBe(false);
  replacement.emit({
    type: 'snapshot',
    rows: marks([{ id: BigInt(2), key: 9 }]),
  });
  await swapped;
  expect(markSource.closed).toBe(true);
  expect(model.arena?.getSlot(0, BigInt(2))).toBe(slot);
  expect(model.arena?.takeChanges().columns.size).toBe(0);
  expect(model.getState().rows).toBe(1);
  model.close();
  expect(replacement.closed).toBe(true);
});

it('rejects a failed replacement but keeps the active source alive', async () => {
  const { model, markSource } = setup();
  await model.start();
  markSource.emit({ type: 'snapshot', rows: marks([]) });
  const replacement = new ManualSource();
  const failure = model.replaceMarks(replacement);
  replacement.onError?.(new Error('replacement failed'));
  await expect(failure).rejects.toThrow('replacement failed');
  expect(markSource.closed).toBe(false);
  expect(replacement.closed).toBe(true);
  model.close();
});

it('cancels a replacement snapshot when navigation starts without retiring active marks', async () => {
  const { model, markSource } = setup();
  await model.start();
  markSource.emit({ type: 'snapshot', rows: marks([{ id: BigInt(1) }]) });
  const replacement = new ManualSource();
  const controller = new AbortController();
  const cancelled = expect(
    model.replaceMarks(replacement, controller.signal)
  ).rejects.toThrow('MARKS_REPLACEMENT_ABORTED');
  controller.abort();
  await cancelled;
  expect(replacement.closed).toBe(true);
  expect(markSource.closed).toBe(false);
  expect(model.getState().rows).toBe(1);
  const next = new ManualSource();
  const installed = model.replaceMarks(next);
  next.emit({ type: 'snapshot', rows: marks([{ id: BigInt(2) }]) });
  await installed;
  expect(markSource.closed).toBe(true);
  model.close();
});

it('cancels a pending replacement on close', async () => {
  const { model, markSource } = setup();
  await model.start();
  markSource.emit({ type: 'snapshot', rows: marks([]) });
  const replacement = new ManualSource();
  const failure = expect(model.replaceMarks(replacement)).rejects.toThrow(
    'MODEL_CLOSED'
  );
  model.close();
  await failure;
  expect(replacement.closed).toBe(true);
});

it('closes late tables if unmounted while their exports are still fetching', async () => {
  const { model, exports, markTable, keyTable } = setup();
  let resolve: ((table: TableHandle) => void) | undefined;
  jest.mocked(exports[0].fetch).mockReturnValue(
    new Promise<TableHandle>(done => {
      resolve = done;
    })
  );
  const starting = model.start();
  model.close();
  resolve?.(markTable);
  await expect(starting).rejects.toThrow('MODEL_CLOSED');
  expect(markTable.close).toHaveBeenCalledTimes(1);
  expect(keyTable.close).toHaveBeenCalledTimes(1);
});

it('releases successfully fetched peers when another export fails', async () => {
  const { model, exports, keyTable, widget } = setup();
  jest.mocked(exports[0].fetch).mockRejectedValue(new Error('fetch failed'));
  await expect(model.start()).rejects.toThrow('fetch failed');
  expect(model.getState().status).toBe('error');
  expect(keyTable.close).toHaveBeenCalledTimes(1);
  expect(widget.close).toHaveBeenCalledTimes(1);
});

it('rejects promptly when a peer fetch is still pending and releases its late table', async () => {
  const { model, exports, keyTable } = setup();
  let resolve: ((table: TableHandle) => void) | undefined;
  jest.mocked(exports[0].fetch).mockRejectedValue(new Error('fetch failed'));
  jest.mocked(exports[1].fetch).mockReturnValue(
    new Promise<TableHandle>(done => {
      resolve = done;
    })
  );
  await expect(model.start()).rejects.toThrow('fetch failed');
  expect(keyTable.close).not.toHaveBeenCalled();
  resolve?.(keyTable);
  await Promise.resolve();
  expect(keyTable.close).toHaveBeenCalledTimes(1);
});

it('rejects initialization when a source reports a synchronous failure', async () => {
  const { model, keySource, markSource } = setup();
  jest.spyOn(keySource, 'start').mockImplementation((_update, onError) => {
    onError(new Error('subscription failed'));
  });
  await expect(model.start()).rejects.toThrow('subscription failed');
  expect(keySource.closed).toBe(true);
  expect(markSource.onUpdate).toBeUndefined();
  model.close();
});

it('does not install a replacement after an observer closes the model', async () => {
  const { model, markSource, keySource } = setup();
  await model.start();
  markSource.emit({ type: 'snapshot', rows: marks([]) });
  keySource.emit({ type: 'snapshot', rows: keys([]) });
  model.subscribe(state => {
    if (state.rows === 1) model.close();
  });
  const replacement = new ManualSource();
  const failure = expect(model.replaceMarks(replacement)).rejects.toThrow(
    'MODEL_CLOSED'
  );
  replacement.emit({ type: 'snapshot', rows: marks([{ id: BigInt(1) }]) });
  await failure;
  expect(model.getState().status).toBe('closed');
  expect(replacement.closed && markSource.closed).toBe(true);
});

it('rejects malformed envelopes before fetching and closes all unfetched references', async () => {
  const { model, widget, exports } = setup();
  jest
    .mocked(widget.getDataAsString)
    .mockReturnValue(
      '{"type":"FIGURE","spec":{},"tables":{"marks":0,"keys":0}}'
    );
  await expect(model.start()).rejects.toThrow('INVALID_MESSAGE');
  exports.forEach(value => {
    expect(value.fetch).not.toHaveBeenCalled();
    expect(value.close).toHaveBeenCalledTimes(1);
  });
});

it('surfaces stream closure and unsupported live messages without leaking references', async () => {
  const { model, events, markSource } = setup();
  await model.start();
  const extra = { close: jest.fn() };
  events.emit('message', {
    exportedObjects: [extra],
    getDataAsString: () => '{"type":"PATCH"}',
  });
  expect(extra.close).toHaveBeenCalledTimes(1);
  expect(model.getState().error?.message).toContain('UNSUPPORTED_MESSAGE');
  expect(markSource.closed).toBe(true);
});

it('surfaces a table failure to observers and releases both sources', async () => {
  const { model, markSource, keySource } = setup();
  await model.start();
  keySource.onError?.(new Error('TABLE_DISCONNECTED'));
  expect(model.getState().error?.message).toBe('TABLE_DISCONNECTED');
  expect(markSource.closed && keySource.closed).toBe(true);
});
