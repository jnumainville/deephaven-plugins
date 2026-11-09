/** @jest-environment node */
import { CalendarScale, wallValue } from '../render/CalendarScale';
import { KeyIndex } from '../model/KeyIndex';
import { MarkArena } from '../model/MarkArena';
import { SonarRenderer } from '../render/SonarRenderer';
import { axisRanges, viewState, restoreView } from '../chart/ViewState';
import { hitValues } from '../chart/HitValues';
import { axisTicks } from '../chart/ticks';
import { resumeAxis, pauseAxis } from '../render/StreamingAxis';
import { makeScale, scaleValue } from '../render/AxisScale';
import { validateSpec } from '../spec/validateSpec';
import type { Spec } from '../spec/sonar-spec';
import { spec, marks, keys } from './fixtures';

const friday = BigInt(Date.parse('2024-03-08T14:30:00Z')) * BigInt(1_000_000);
const monday = BigInt(Date.parse('2024-03-11T13:30:00Z')) * BigInt(1_000_000);
const session = BigInt('23400000000000');

/** Match the producer's exact session dictionary rows. */
function calendarKeys() {
  return keys([
    {
      id: BigInt(11),
      kind: 2,
      axis: 'x',
      label: JSON.stringify([String(friday), String(friday + session), '0']),
    },
    {
      id: BigInt(12),
      kind: 2,
      axis: 'x',
      label: JSON.stringify([
        String(monday),
        String(monday + session),
        String(session),
      ]),
    },
  ]);
}

/** Exercise calendar coordinates through the actual renderer, not only conversion helpers. */
function fixture() {
  const base = spec();
  const value: Spec = {
    ...base,
    layers: base.layers.map(layer => ({
      ...layer,
      channels: {
        ...layer.channels,
        x: { ...layer.channels.x, dtype: 'java.time.Instant' },
        'wall:x': {
          ...layer.channels.x,
          slot: 'I1',
          dtype: 'java.time.Instant',
        },
      },
    })),
    panes: base.panes.map(pane => ({
      ...pane,
      axes: {
        ...pane.axes,
        x: {
          type: 'time',
          side: null,
          options: {
            calendar: 'TEST',
            follow: true,
            window: 'PT1H',
            window_span: '3600000000000',
          },
        },
      },
    })),
  };
  const batch = marks([
    { id: BigInt(1), x: BigInt(1), y: 1 },
    { id: BigInt(2), x: session + BigInt(1), y: 2 },
  ]);
  const raw = marks([
    { id: BigInt(1), x: friday + BigInt(1) },
    { id: BigInt(2), x: monday + BigInt(1) },
  ]);
  const columns = new Map(batch.columns);
  for (const suffix of ['Hi', 'Lo']) {
    const column = raw.columns.get(`I0${suffix}`);
    if (column === undefined) throw new Error('Missing fixture column');
    columns.set(`I1${suffix}`, column);
  }
  const arena = new MarkArena(value);
  arena.apply({ type: 'snapshot', rows: { ...batch, columns } });
  const index = new KeyIndex();
  index.apply({ type: 'snapshot', rows: calendarKeys() });
  const renderer = new SonarRenderer(value, arena, index, {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  });
  renderer.sync();
  const axis = renderer.axes.get('x');
  if (axis === undefined || axis.calendar === undefined) {
    throw new Error('Missing calendar axis');
  }
  return { renderer, axis, arena, index, value };
}

it('inverts exact nanoseconds across DST/weekends and resolves collapsed seams to next open', () => {
  const { axis } = fixture();
  const { calendar } = axis;
  expect(calendar?.toBusiness(friday + BigInt(1))).toBe(BigInt(1));
  expect(calendar?.toBusiness(monday + BigInt(1))).toBe(session + BigInt(1));
  expect(calendar?.toBusiness(friday + session + BigInt('3600000000000'))).toBe(
    session
  );
  expect(calendar?.toWall(session)).toBe(monday);
  expect(calendar?.toWall(session + BigInt(1))).toBe(monday + BigInt(1));
});

it('keeps follow windows in business time but hover, ticks and event ranges in wall time', () => {
  const { renderer, axis, arena, index, value } = fixture();
  expect(axis.automatic.origin).toBe(session + BigInt(1));
  expect(axisRanges(renderer).x[1]).toBe(String(monday + BigInt(1)));
  const chart = renderer.chartAxes();
  const hit = hitValues(
    1,
    value.layers[0],
    arena,
    index,
    renderer.axes,
    chart,
    (_axis, scalar) => String(scalar)
  );
  expect(hit?.values.x).toBe(String(monday + BigInt(1)));
  expect(hit?.values['wall:x']).toBeUndefined();
  expect(hit?.x).toBe(1);
  const x = chart.find(a => a.dimension === 'x');
  if (x === undefined) throw new Error('Missing chrome axis');
  const ticks = axisTicks(x, (_axis, scalar) => String(scalar));
  expect(ticks.length).toBeGreaterThan(0);
  expect(ticks.every(tick => BigInt(tick.label) >= friday)).toBe(true);
  pauseAxis(axis);
  const saved = viewState(renderer, 'pan');
  resumeAxis(axis, 'all');
  expect(
    wallValue(axis.automatic, scaleValue(axis.automatic, 0))
  ).toBeDefined();
  restoreView(renderer, saved);
  expect(viewState(renderer, 'pan')).toEqual(saved);
  expect(
    axis.calendar?.bands(axis.manual ?? axis.automatic).length
  ).toBeGreaterThan(0);
});

it('converts explicit ranges at the edge and never rebuilds immutable sessions for data-only syncs', () => {
  const { renderer, axis, value } = fixture();
  const original = axis.calendar;
  renderer.sync();
  expect(axis.calendar).toBe(original);
  expect(original?.toBusiness(monday + BigInt(7))).toBe(session + BigInt(7));
  const scale = makeScale(
    {
      ...value.panes[0].axes.x,
      options: { range: [String(friday), String(monday + BigInt(7))] },
    },
    value.layers[0].channels.x,
    undefined,
    original
  );
  expect(scaleValue(scale, scale.min)).toBe(BigInt(0));
  expect(scaleValue(scale, scale.max)).toBe(session + BigInt(7));
  expect(wallValue(scale, scaleValue(scale, scale.max))).toBe(
    monday + BigInt(7)
  );
  expect(original?.bands(scale, 1)).toEqual([]);
});

it('validates raw slot contracts for secondary calendar endpoints', () => {
  const { value } = fixture();
  expect(validateSpec(value)).toBe(value);
  const layer = value.layers[0];
  const end = { ...layer.channels.x, slot: 'I2' };
  const withEnd = {
    ...value,
    layers: [{ ...layer, channels: { ...layer.channels, x2: end } }],
  };
  expect(() => validateSpec(withEnd)).toThrow('INVALID_CALENDAR');
  expect(() =>
    validateSpec({
      ...withEnd,
      layers: [
        {
          ...withEnd.layers[0],
          channels: { ...withEnd.layers[0].channels, 'wall:x2': end },
        },
      ],
    })
  ).toThrow('INVALID_CALENDAR');
});

it('rejects malformed, overlapping and discontinuous schedules', () => {
  const index = new KeyIndex();
  index.apply({ type: 'snapshot', rows: calendarKeys() });
  const entries = index.calendarEntries(0, 'x');
  expect(() => new CalendarScale([])).toThrow('INVALID_CALENDAR');
  expect(
    () => new CalendarScale([{ ...entries[0], label: '["1","0","0"]' }])
  ).toThrow('INVALID_CALENDAR');
  expect(
    () =>
      new CalendarScale([
        entries[0],
        {
          ...entries[1],
          label: JSON.stringify([
            String(monday),
            String(monday + session),
            '3',
          ]),
        },
      ])
  ).toThrow('INVALID_CALENDAR');
});
