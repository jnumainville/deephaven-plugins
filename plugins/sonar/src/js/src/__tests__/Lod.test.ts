/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { SonarRenderer } from '../render/SonarRenderer';
import { lodChoices } from '../render/LodSelection';
import { LodRequests } from '../model/LodRequests';
import type { DeltaSource } from '../transport/DeltaSource';
import { sourceSummary, sourceExtent, validateLod } from '../model/LodMetadata';
import type { Spec, Layer, Channel } from '../spec/sonar-spec';
import type { TableHandle, WidgetHandle } from '../transport/jsapi/JsApiEvents';
import { spec, marks, keys, mockTable, ManualSource, Events } from './fixtures';

/** Present a tiny delivered level backed by a much larger whole-source summary. */
function fixture(log = false, floating = false) {
  const base = spec();
  const value: Spec = {
    ...base,
    panes: base.panes.map(pane => ({
      ...pane,
      axes: {
        ...pane.axes,
        y: { ...pane.axes.y, type: log ? 'log' : pane.axes.y.type },
      },
    })),
    levels: [0, 1, 2, 3, 4],
    layers: base.layers.map(layer => ({
      ...layer,
      channels: {
        ...layer.channels,
        ...(floating
          ? {
              x: {
                ...layer.channels.x,
                type: 'f64',
                dtype: 'double',
                slot: 'F1',
              },
            }
          : {}),
      },
      options: {
        lod: {
          algorithm: 'm4',
          widths: ['1', '4', '16', '64'],
          max_raw_rows: 100,
        },
      },
    })),
  };
  const arena = new MarkArena(value);
  const initial = marks([
    { id: BigInt(1), x: BigInt(100), y: 1, lod: 4 },
    { id: BigInt(2), x: BigInt(200), y: 2, lod: 4 },
  ]);
  arena.apply({
    type: 'snapshot',
    rows: floating
      ? {
          ...initial,
          columns: new Map([
            ...initial.columns,
            ['F1', new Float64Array([100, 200])],
          ]),
        }
      : initial,
  });
  const index = new KeyIndex();
  index.apply({
    type: 'snapshot',
    rows: keys([
      { id: BigInt(7) },
      {
        id: BigInt(9),
        kind: 3,
        label:
          '{"count":1000000,"x":["0","100000"],"y":["-10","10"],"positive_y":["1","1000"]}',
      },
    ]),
  });
  const backend = { sync: jest.fn(), draw: jest.fn(), dispose: jest.fn() };
  const renderer = new SonarRenderer(value, arena, index, backend);
  renderer.sync();
  return { renderer, arena, index, backend };
}

it('draws delivered LOD groups and keeps whole-source bounds while refining to exact raw views', () => {
  const { renderer, arena, backend } = fixture();
  expect(renderer.groups.size).toBe(1);
  expect([...renderer.groups.values()][0].id).toBe('0/4/7');
  expect(backend.sync).toHaveBeenCalled();
  const axis = renderer.layerAxis(0, 'x');
  expect(axis.liveExtent).toEqual([BigInt(0), BigInt(200)]);
  expect(axis.fitted).toMatchObject({
    origin: BigInt(0),
    min: -4000,
    max: 104000,
  });
  const { fitted } = axis;
  expect(lodChoices(renderer, 800, 600)[0].level).toBeGreaterThan(0);
  axis.manual = { ...axis.automatic, origin: BigInt(150), min: 0, max: 1 };
  const choice = lodChoices(renderer, 800, 600)[0];
  expect(choice.level).toBe(0);
  expect(choice.range?.every(value => BigInt(value) >= BigInt(148))).toBe(true);
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id: BigInt(3), x: BigInt(150) }]),
  });
  renderer.sync();
  expect([...renderer.groups.values()].map(group => group.id)).toEqual([
    '0/0/7',
  ]);
  expect(axis.manual?.origin).toBe(BigInt(150));
  expect(axis.liveExtent).toEqual([BigInt(0), BigInt(150)]);
  expect(axis.fitted).toEqual(fitted);
});

it('uses positive whole-source bounds for log axes instead of the filtered aggregate range', () => {
  const { renderer } = fixture(true);
  expect(renderer.layerAxis(0, 'y').liveExtent).toEqual([1, 1000]);
});

it('holds following ticks at delivered geometry and requests an engine-following window', () => {
  const { renderer } = fixture();
  const axis = renderer.layerAxis(0, 'x');
  axis.following = true;
  axis.window = BigInt(100);
  renderer.sync();
  expect(axis.liveExtent?.[1]).toBe(BigInt(200));
  const choice = lodChoices(renderer, 800, 600)[0];
  expect(choice).toMatchObject({ follow: true, range: ['0', '200'] });
  axis.automatic = { ...axis.automatic, origin: BigInt(100000) };
  expect(lodChoices(renderer, 800, 600)[0]).toEqual(choice);
  axis.manual = axis.automatic;
  expect(lodChoices(renderer, 800, 600)[0].follow).not.toBe(true);
});

it('budgets M4 representatives across source groups instead of multiplying pixel density per trace', () => {
  const { renderer, index } = fixture();
  const axis = renderer.layerAxis(0, 'x');
  axis.manual = { ...axis.automatic, origin: BigInt(50000), min: 0, max: 1000 };
  const single = lodChoices(renderer, 800, 600)[0].level;
  index.apply({
    type: 'delta',
    added: keys(
      Array.from({ length: 7 }, (_, i) => ({
        id: BigInt(20 + i),
        row: 100 + i,
      }))
    ),
    modified: { rowKeys: new Float64Array(), columns: new Map() },
    removed: new Float64Array(),
  });
  expect(lodChoices(renderer, 800, 600)[0].level).toBeGreaterThan(single);
});

it('requests finite ordered raw ranges when floating-point zoom endpoints coincide', () => {
  const { renderer } = fixture(false, true);
  const axis = renderer.layerAxis(0, 'x');
  for (const origin of [0, 25000, Number.MAX_VALUE]) {
    axis.manual = { ...axis.automatic, origin, min: 0, max: 1e-20 };
    const choice = lodChoices(renderer, 800, 600)[0];
    expect(choice.level).toBe(0);
    const range = choice.range?.map(Number);
    expect(range?.every(Number.isFinite)).toBe(true);
    expect(range?.[0]).toBeLessThan(range?.[1] ?? NaN);
  }
});

it('retains exact source nanoseconds and rejects malformed summary data', () => {
  const value = sourceSummary(
    '{"count":2,"x":["1700000000000000001","1700000000000000002"]}'
  );
  expect(value.bounds.x?.[0]).toBe('1700000000000000001');
  expect(() => sourceSummary('{"count":-1}')).toThrow('INVALID_LOD_METADATA');
  expect(() => sourceSummary('{"count":1,"x":["NaN","2"]}')).toThrow(
    'INVALID_LOD_METADATA'
  );
  expect(() => sourceSummary('{"count":1,"x":["","2"]}')).toThrow(
    'INVALID_LOD_METADATA'
  );
  expect(() =>
    sourceExtent(
      sourceSummary('{"count":1,"x":["1.5","2"]}'),
      'x',
      spec().layers[0].channels.x
    )
  ).toThrow('INVALID_LOD_METADATA');
});

it('validates exact ordered widths, declared levels and typed bucket channels', () => {
  const channels: Record<string, Channel> = { ...spec().layers[0].channels };
  const layer: Layer = {
    ...spec().layers[0],
    channels,
    options: { lod: { algorithm: 'm4', widths: ['1', '4'], max_raw_rows: 10 } },
  };
  for (const [index, name] of [
    'start',
    'end',
    'count',
    'min',
    'max',
    'first',
    'last',
  ].entries()) {
    const prototype = layer.channels[index < 3 ? 'x' : 'y'];
    channels[`lod:${name}`] = {
      ...prototype,
      column: `__lod_${name}`,
      slot: `${index < 3 ? 'I' : 'F'}${index + 1}`,
    };
  }
  expect(() => validateLod(layer, [0, 1, 2])).not.toThrow();
  for (const widths of [
    ['1', '1'],
    ['1', '9223372036854775808'],
    ['0', '4'],
  ]) {
    expect(() =>
      validateLod(
        {
          ...layer,
          options: { lod: { algorithm: 'm4', widths, max_raw_rows: 10 } },
        },
        [0, 1, 2]
      )
    ).toThrow('INVALID_LOD_METADATA');
  }
  expect(() => validateLod(layer, [0, 1])).toThrow('INVALID_LOD_METADATA');
  expect(() =>
    validateLod({ ...layer, channels: spec().layers[0].channels }, [0, 1, 2])
  ).toThrow('INVALID_LOD_METADATA');
});

it('coalesces requests and waits for replacement snapshots before requesting the latest view', async () => {
  jest.useFakeTimers();
  const events = new Events();
  const widget: WidgetHandle = {
    exportedObjects: [],
    close: jest.fn(),
    getDataAsString: () => '',
    addEventListener: events.addEventListener.bind(events),
    sendMessage: jest.fn(),
  };
  const { table } = mockTable();
  const source = new ManualSource();
  let finish: (() => void) | undefined;
  const replace = jest.fn(
    () =>
      new Promise<void>(resolve => {
        finish = resolve;
      })
  );
  const fail = jest.fn();
  const requests = new LodRequests(widget, () => source, replace, fail);
  expect(requests.ready).toBe(false);
  const loading = jest.fn();
  requests.subscribe(loading);
  expect(loading.mock.calls).toEqual([[false]]);
  requests.update([{ layer: 0, level: 4 }]);
  requests.update([{ layer: 0, level: 3 }]);
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(1);
  expect(loading.mock.calls).toEqual([[false], [true]]);
  expect(
    JSON.parse(jest.mocked(widget.sendMessage!).mock.calls[0][0] as string)
      .layers[0].level
  ).toBe(3);
  requests.update([{ layer: 0, level: 0, range: ['100', '110'] }]);
  const exported = {
    type: 'Table',
    fetch: jest.fn(async () => table),
    close: jest.fn(),
    reexport: jest.fn(),
  };
  expect(
    requests.receive(
      { type: 'LOD_MARKS', request: 1 },
      { exportedObjects: [exported] }
    )
  ).toBe(true);
  await jest.advanceTimersByTimeAsync(100);
  expect(replace).toHaveBeenCalledTimes(1);
  expect(widget.sendMessage).toHaveBeenCalledTimes(1);
  finish?.();
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(2);
  expect(loading.mock.calls).toEqual([[false], [true]]);
  requests.receive(
    { type: 'LOD_MARKS', request: 2 },
    { exportedObjects: [exported] }
  );
  await jest.advanceTimersByTimeAsync(0);
  finish?.();
  await jest.advanceTimersByTimeAsync(0);
  expect(loading.mock.calls).toEqual([[false], [true], [false]]);
  expect(requests.ready).toBe(true);
  requests.update([{ layer: 0, level: 2 }]);
  requests.update([{ layer: 0, level: 0, range: ['100', '110'] }]);
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(2);
  requests.close();
  expect(loading.mock.calls).toEqual([[false], [true], [false]]);
  expect(table.close).toHaveBeenCalledTimes(2);
  expect(fail).not.toHaveBeenCalled();
  jest.useRealTimers();
});

it('closes late replacement tables and rejects duplicate responses without another fetch', async () => {
  jest.useFakeTimers();
  const events = new Events();
  const widget: WidgetHandle = {
    exportedObjects: [],
    close: jest.fn(),
    getDataAsString: () => '',
    addEventListener: events.addEventListener.bind(events),
    sendMessage: jest.fn(),
  };
  const { table } = mockTable();
  let finish: (() => void) | undefined;
  const replace = jest.fn(
    () =>
      new Promise<void>(resolve => {
        finish = resolve;
      })
  );
  const fail = jest.fn();
  const requests = new LodRequests(
    widget,
    () => new ManualSource(),
    replace,
    fail
  );
  requests.update([{ layer: 0, level: 1 }]);
  await jest.advanceTimersByTimeAsync(100);
  const reference = {
    type: 'Table',
    fetch: jest.fn(async () => table),
    close: jest.fn(),
    reexport: jest.fn(),
  };
  requests.receive(
    { type: 'LOD_MARKS', request: 1 },
    { exportedObjects: [reference] }
  );
  await jest.advanceTimersByTimeAsync(0);
  const duplicate = { ...reference, fetch: jest.fn(), close: jest.fn() };
  expect(() =>
    requests.receive(
      { type: 'LOD_MARKS', request: 1 },
      { exportedObjects: [duplicate] }
    )
  ).toThrow('INVALID_LOD_RESPONSE');
  expect(duplicate.close).toHaveBeenCalledTimes(1);
  expect(duplicate.fetch).not.toHaveBeenCalled();
  requests.close();
  finish?.();
  await jest.advanceTimersByTimeAsync(0);
  expect(table.close).toHaveBeenCalledTimes(1);
  expect(fail).not.toHaveBeenCalled();
  jest.useRealTimers();
});

it('holds requests for the full gesture and discards obsolete replies without fetching marks', async () => {
  jest.useFakeTimers();
  const widget: WidgetHandle = {
    exportedObjects: [],
    close: jest.fn(),
    getDataAsString: () => '',
    addEventListener: () => () => undefined,
    sendMessage: jest.fn(),
  };
  const replace = jest.fn(async () => undefined);
  const fail = jest.fn();
  const requests = new LodRequests(
    widget,
    () => new ManualSource(),
    replace,
    fail
  );
  requests.update([{ layer: 0, level: 4 }]);
  await jest.advanceTimersByTimeAsync(100);
  requests.setNavigating(true);
  const exported = {
    type: 'Table',
    fetch: jest.fn(async () => mockTable().table),
    close: jest.fn(),
    reexport: jest.fn(),
  };
  requests.receive(
    { type: 'LOD_MARKS', request: 1 },
    { exportedObjects: [exported] }
  );
  for (const level of [3, 2, 1]) {
    requests.update([{ layer: 0, level }]);
  }
  await jest.advanceTimersByTimeAsync(3000);
  expect(widget.sendMessage).toHaveBeenCalledTimes(1);
  expect(exported.fetch).not.toHaveBeenCalled();
  expect(replace).not.toHaveBeenCalled();
  requests.setNavigating(false);
  expect(exported.close).toHaveBeenCalledTimes(1);
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(2);
  expect(
    JSON.parse(jest.mocked(widget.sendMessage!).mock.calls[1][0] as string)
      .layers
  ).toEqual([{ layer: 0, level: 1 }]);
  requests.close();
  expect(fail).not.toHaveBeenCalled();
  jest.useRealTimers();
});

it('holds a table fetched across a gesture and closes it if navigation supersedes it', async () => {
  jest.useFakeTimers();
  const widget: WidgetHandle = {
    exportedObjects: [],
    close: jest.fn(),
    getDataAsString: () => '',
    addEventListener: () => () => undefined,
    sendMessage: jest.fn(),
  };
  const { table } = mockTable();
  let fetched: ((value: TableHandle) => void) | undefined;
  const exported = {
    type: 'Table',
    fetch: () =>
      new Promise<TableHandle>(resolve => {
        fetched = resolve;
      }),
    close: jest.fn(),
    reexport: jest.fn(),
  };
  const replace = jest.fn(async () => undefined);
  const fail = jest.fn();
  const requests = new LodRequests(
    widget,
    () => new ManualSource(),
    replace,
    fail
  );
  requests.update([{ layer: 0, level: 4 }]);
  await jest.advanceTimersByTimeAsync(100);
  requests.receive(
    { type: 'LOD_MARKS', request: 1 },
    { exportedObjects: [exported] }
  );
  requests.setNavigating(true);
  fetched?.(table);
  await jest.advanceTimersByTimeAsync(1000);
  expect(replace).not.toHaveBeenCalled();
  requests.update([{ layer: 0, level: 1 }]);
  requests.setNavigating(false);
  expect(table.close).toHaveBeenCalledTimes(1);
  expect(replace).not.toHaveBeenCalled();
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(2);
  requests.close();
  expect(fail).not.toHaveBeenCalled();
  jest.useRealTimers();
});

it('cancels an already-subscribed replacement at gesture start and retries only after settling', async () => {
  jest.useFakeTimers();
  const widget: WidgetHandle = {
    exportedObjects: [],
    close: jest.fn(),
    getDataAsString: () => '',
    addEventListener: () => () => undefined,
    sendMessage: jest.fn(),
  };
  const { table } = mockTable();
  const exported = {
    type: 'Table',
    fetch: async () => table,
    close: jest.fn(),
    reexport: jest.fn(),
  };
  const replace = jest.fn(
    (_source: DeltaSource, signal: AbortSignal) =>
      new Promise<void>((_resolve, reject) => {
        signal.addEventListener(
          'abort',
          () => reject(new Error('MARKS_REPLACEMENT_ABORTED')),
          { once: true }
        );
      })
  );
  const fail = jest.fn();
  const requests = new LodRequests(
    widget,
    () => new ManualSource(),
    replace,
    fail
  );
  requests.update([{ layer: 0, level: 4 }]);
  await jest.advanceTimersByTimeAsync(100);
  requests.receive(
    { type: 'LOD_MARKS', request: 1 },
    { exportedObjects: [exported] }
  );
  await jest.advanceTimersByTimeAsync(0);
  expect(replace).toHaveBeenCalledTimes(1);
  requests.setNavigating(true);
  await jest.advanceTimersByTimeAsync(1000);
  expect(table.close).toHaveBeenCalledTimes(1);
  expect(widget.sendMessage).toHaveBeenCalledTimes(1);
  requests.update([{ layer: 0, level: 1 }]);
  requests.setNavigating(false);
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(2);
  expect(fail).not.toHaveBeenCalled();
  requests.close();
  jest.useRealTimers();
});

it('discards replies for replaced figure tables and re-requests the view on resume', async () => {
  jest.useFakeTimers();
  const events = new Events();
  const widget: WidgetHandle = {
    exportedObjects: [],
    close: jest.fn(),
    getDataAsString: () => '',
    addEventListener: events.addEventListener.bind(events),
    sendMessage: jest.fn(),
  };
  const fail = jest.fn();
  const requests = new LodRequests(
    widget,
    () => new ManualSource(),
    jest.fn(async () => undefined),
    fail
  );
  requests.update([{ layer: 0, level: 1 }]);
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(1);
  expect(requests.reset()).toBeUndefined();
  const stale = {
    type: 'Table',
    fetch: jest.fn(),
    close: jest.fn(),
    reexport: jest.fn(),
  };
  expect(
    requests.receive(
      { type: 'LOD_MARKS', request: 1 },
      { exportedObjects: [stale] }
    )
  ).toBe(true);
  expect(stale.close).toHaveBeenCalledTimes(1);
  expect(stale.fetch).not.toHaveBeenCalled();
  requests.update([{ layer: 0, level: 2 }]);
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(1);
  requests.resume();
  await jest.advanceTimersByTimeAsync(100);
  expect(widget.sendMessage).toHaveBeenCalledTimes(2);
  expect(JSON.parse(jest.mocked(widget.sendMessage!).mock.calls[1][0])).toEqual(
    { type: 'LOD_VIEW', request: 2, layers: [{ layer: 0, level: 2 }] }
  );
  expect(fail).not.toHaveBeenCalled();
  requests.close();
  jest.useRealTimers();
});
