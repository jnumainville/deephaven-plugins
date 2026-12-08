/** @jest-environment node */
import type { dh } from '@deephaven/jsapi-types';
import { axisTicks, tickFormatter } from '../chart/ticks';
import type { ChartAxis } from '../render/SonarRenderer';
import { makeScale, navigateScale } from '../render/AxisScale';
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
    '#,##0',
    expect.any(Number)
  );
  format(numeric, 1.25);
  expect(api.i18n.NumberFormat.format).toHaveBeenLastCalledWith(
    '#,##0.00',
    1.25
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

it('fits measured labels to each pane and keeps explicit tick formats', () => {
  const value = axis();
  const metrics = { measure: (text: string) => text.length * 8, height: 14 };
  const format = (_axis: ChartAxis, raw: number | bigint): string =>
    `value ${raw}`;
  const wide = axisTicks(
    { ...value, viewport: { x: 0, y: 0, width: 800, height: 300 } },
    format,
    metrics
  );
  const small = axisTicks(
    { ...value, viewport: { x: 0, y: 0, width: 160, height: 60 } },
    format,
    metrics
  );
  expect(small.length).toBeLessThan(wide.length);
  let previous = -Infinity;
  for (const tick of small) {
    const center = tick.position * 160 + (tick.offset ?? 0);
    const half = metrics.measure(tick.label) / 2;
    expect(center - half).toBeGreaterThanOrEqual(0);
    expect(center - half).toBeGreaterThan(previous);
    expect(center + half).toBeLessThanOrEqual(160);
    previous = center + half;
  }
  const configured = jest.fn(() => 'explicit');
  axisTicks({ ...value, options: { tick_format: '0.00000' } }, configured);
  expect(configured.mock.calls.length).toBeGreaterThan(0);
  expect(configured).toHaveBeenCalledWith(
    expect.objectContaining({ options: { tick_format: '0.00000' } }),
    expect.any(Number)
  );
});

it('aligns numeric ticks independently of the data origin and shortens temporal axes only', () => {
  const value = axis();
  const patterns: unknown[] = [];
  const format = (display: ChartAxis, raw: number | bigint): string => {
    patterns.push(display.options.tick_format);
    if (display.options.tick_format === 'yyyy-MM-dd') return '2027-01-15';
    return String(raw);
  };
  const numeric = {
    ...value,
    scale: { ...value.scale, origin: 99.0001, min: 0, max: 2 },
  };
  expect(axisTicks(numeric, format).map(tick => tick.label)).toEqual([
    '99.5',
    '100',
    '100.5',
    '101',
  ]);
  const temporal = {
    ...value,
    scale: {
      ...value.scale,
      type: 'time' as const,
      dtype: 'java.time.Instant',
      origin: BigInt('1800000000000000000'),
      min: 0,
      max: 5000000000,
    },
  };
  const ticks = axisTicks(temporal, format);
  expect(patterns).toContain('HH:mm:ss');
  expect(patterns).toContain('yyyy-MM-dd z');
  expect(ticks[0].context).toBe('1800000000000000000');
  expect(temporal.options.tick_format).toBeUndefined();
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

it('draws no ticks for a data-free axis until data or an explicit range exists', () => {
  const channel = spec().layers[0].channels.y;
  const linear = { type: 'linear' as const, side: null, options: {} };
  const empty = makeScale(linear, channel);
  expect(axisTicks({ ...axis(), scale: empty }, () => '')).toEqual([]);
  expect(makeScale(linear, channel, [0, 100]).empty).toBeUndefined();
  expect(
    makeScale({ ...linear, options: { range: [0, 5] } }, channel).empty
  ).toBeUndefined();
  // Navigating gives the axis an explicit domain.
  expect(navigateScale(empty, 0.5, 0.5).empty).toBeUndefined();
});
