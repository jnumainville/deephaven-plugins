/** @jest-environment node */
import type { dh } from '@deephaven/jsapi-types';
import { axisTicks, tickFormatter } from '../chart/ticks';
import type { ChartAxis } from '../render/SonarRenderer';
import { makeScale } from '../render/AxisScale';
import { spec } from './fixtures';

/** Build a numeric axis without importing any browser-side chart component. */
function axis(): ChartAxis {
  return {
    id: 'x',
    dimension: 'x',
    side: 'bottom',
    offset: 0,
    categories: [],
    options: {},
    scale: makeScale(
      { type: 'linear', side: null, options: {} },
      spec().layers[0].channels.y,
      [0, 100]
    ),
  };
}

it('generates nice bounded ticks and formats exact nanoseconds in the user timezone', () => {
  const zone = { id: 'America/New_York' } as dh.i18n.TimeZone;
  const api = {
    i18n: {
      TimeZone: { getTimeZone: jest.fn(() => zone) },
      DateTimeFormat: { format: jest.fn(() => 'local date') },
      NumberFormat: { format: jest.fn(() => 'number') },
    },
  };
  const format = tickFormatter(
    api,
    'America/New_York',
    'yyyy-MM-dd HH:mm:ss',
    '#,##0.00',
    '#,##0'
  );
  const numeric = axis();
  const ticks = axisTicks(numeric, format);
  expect(ticks.length).toBeGreaterThan(2);
  expect(ticks.length).toBeLessThan(12);
  expect(api.i18n.NumberFormat.format).toHaveBeenCalledWith(
    '#,##0.00',
    expect.any(Number)
  );
  const nanos = BigInt('1794000000000000001');
  format(
    {
      ...numeric,
      scale: { ...numeric.scale, type: 'time', dtype: 'java.time.Instant' },
    },
    nanos
  );
  expect(api.i18n.DateTimeFormat.format).toHaveBeenLastCalledWith(
    'yyyy-MM-dd HH:mm:ss',
    nanos.toString(),
    zone
  );
  expect(api.i18n.TimeZone.getTimeZone).toHaveBeenCalledWith(
    'America/New_York'
  );
});

it('treats LocalDate and LocalTime as wall values and samples category labels', () => {
  const api = {
    i18n: {
      TimeZone: { getTimeZone: jest.fn(id => ({ id }) as dh.i18n.TimeZone) },
      DateTimeFormat: { format: jest.fn(() => 'date') },
      NumberFormat: { format: jest.fn(() => 'number') },
    },
  };
  const format = tickFormatter(api, 'Asia/Tokyo', 'pattern', '0.0', '0');
  const value = axis();
  format(
    {
      ...value,
      scale: { ...value.scale, type: 'time', dtype: 'java.time.LocalDate' },
    },
    BigInt(1)
  );
  expect(api.i18n.DateTimeFormat.format).toHaveBeenLastCalledWith(
    'yyyy-MM-dd',
    '86400000000000',
    { id: 'UTC' }
  );
  const categories = ['A', 'B', 'C'];
  const categorical = {
    ...value,
    categories,
    scale: {
      ...value.scale,
      type: 'category' as const,
      origin: 0,
      min: -0.5,
      max: 2.5,
    },
  };
  expect(axisTicks(categorical, format).map(tick => tick.label)).toEqual(
    categories
  );
});
