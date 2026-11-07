/** @jest-environment node */
import {
  JsApiDeltaSource,
  readBatch,
} from '../transport/jsapi/JsApiDeltaSource';
import { readRowKey, readLong, joinInt64 } from '../model/int64';
import { api, mockTable, tableData, marks } from './fixtures';
import { deltaSourceContract } from './deltaSourceContract';

deltaSourceContract('JS API', () => {
  const { table, events, tableEvents } = mockTable();
  return {
    source: new JsApiDeltaSource(api, table),
    update: (rows, added, modified, removed) =>
      events.emit('updated', tableData(rows, added, modified, removed)),
    disconnect: () => tableEvents.emit('disconnect', undefined),
  };
});

it('guards numeric physical keys before rounding and preserves int64 semantic values', () => {
  expect(readRowKey('9007199254740991')).toBe(Number.MAX_SAFE_INTEGER);
  expect(
    readRowKey({
      asNumber: () => 123,
      toString: () => {
        throw new Error('Unnecessary long string allocation');
      },
    })
  ).toBe(123);
  expect(() =>
    readRowKey({ asNumber: () => 2 ** 53, toString: () => '9007199254740993' })
  ).toThrow('UNSAFE_ROW_KEY');
  expect(() => readRowKey('9007199254740992')).toThrow('UNSAFE_ROW_KEY');
  expect(() => readRowKey('-9007199254740992')).toThrow('UNSAFE_ROW_KEY');
  expect(() => readLong(Number.MAX_SAFE_INTEGER + 1)).toThrow('INVALID_INT64');
  expect(() => readLong('9223372036854775808')).toThrow('INVALID_INT64');
  expect(readLong({ toString: () => '-9223372036854775807' })).toBe(
    BigInt('-9223372036854775807')
  );
  expect(joinInt64(2097152, 1)).toBe(BigInt('9007199254740993'));
  expect(joinInt64(null, null)).toBe(BigInt('-9223372034707292160'));
});

it('reads only added/modified cells, not every unchanged row or the rows accessor', () => {
  const { table, events, subscription, tableEvents } = mockTable();
  const source = new JsApiDeltaSource(api, table);
  const onUpdate = jest.fn();
  source.start(onUpdate, error => {
    throw error;
  });
  const rows = marks(
    Array.from({ length: 100 }, (_, i) => ({ id: BigInt(i) }))
  );
  events.emit(
    'updated',
    tableData(marks(Array.from({ length: 99 }, (_, i) => ({ id: BigInt(i) }))))
  );
  const update = tableData(rows, [99], [1], []);
  Object.defineProperty(update, 'rows', {
    get: () => {
      throw new Error('row-major scan');
    },
  });
  events.emit('updated', update);
  expect(update.getData).toHaveBeenCalledTimes(rows.columns.size * 2);
  expect(table.subscribe).toHaveBeenCalledTimes(1);
  expect(table.subscribe).toHaveBeenCalledWith(table.columns, 1000);
  source.close();
  expect(subscription.close).toHaveBeenCalledTimes(1);
  expect(table.close).not.toHaveBeenCalled();
  expect(events.listenerCount + tableEvents.listenerCount).toBe(0);
});

it('restores raw null int32 words and NaN while never converting long hashes to numbers', () => {
  const values = marks([
    { id: BigInt(0), group: BigInt('9223372036854775807') },
  ]);
  const data = tableData(values);
  const original = data.getData;
  data.getData = (key, definition) =>
    definition.name === 'RowIdLo' || definition.name === 'F0'
      ? null
      : original(key, definition);
  const batch = readBatch(data, data.fullIndex);
  expect(batch.columns.get('RowIdLo')).toEqual(Int32Array.of(-2147483648));
  expect(batch.columns.get('F0')).toEqual(Float64Array.of(NaN));
  expect(batch.columns.get('GroupId')).toEqual(
    BigInt64Array.of(BigInt('9223372036854775807'))
  );
});

it('surfaces invalid update errors once and releases the subscription', () => {
  const { table, events, subscription } = mockTable();
  const source = new JsApiDeltaSource(api, table);
  const errors = jest.fn();
  source.start(jest.fn(), errors);
  events.emit('updated', tableData(marks([{ id: BigInt(0), key: 2 ** 53 }])));
  expect(errors.mock.calls[0][0].message).toContain('UNSAFE_ROW_KEY');
  expect(subscription.close).toHaveBeenCalledTimes(1);
});

it('passes native long row keys to getData without its numeric int32 coercion', () => {
  const rows = marks([{ id: BigInt(1), key: 2 ** 40 }]);
  const data = tableData(rows);
  const original = data.getData;
  data.getData = jest.fn((key, definition) => {
    if (typeof key === 'number') throw new Error('int32 row-key truncation');
    return original(key, definition);
  });
  expect(readBatch(data, data.fullIndex)).toEqual(rows);
});

it('reports invalid update intervals before opening a subscription', () => {
  const { table } = mockTable();
  const error = jest.fn();
  new JsApiDeltaSource(api, table, undefined, 0).start(jest.fn(), error);
  expect(error.mock.calls[0][0].message).toContain('INVALID_UPDATE_INTERVAL');
  expect(table.subscribe).not.toHaveBeenCalled();
});
