/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { SonarRenderer } from '../render/SonarRenderer';
import {
  pauseAxis,
  resumeAxis,
  validateStreaming,
} from '../render/StreamingAxis';
import { scaleValue } from '../render/AxisScale';
import { parseViewState, restoreView, viewState } from '../chart/ViewState';
import type { Spec, Json } from '../spec/sonar-spec';
import { delta, marks, spec } from './fixtures';

const origin = BigInt('1700000000000000001');

/** Drive exact streaming ranges through the production arena/bounds pipeline. */
function fixture(
  options: Record<string, Json>,
  annotation = false,
  empty = false
) {
  const base = spec();
  const value: Spec = {
    ...base,
    layers: [
      {
        ...base.layers[0],
        channels: {
          ...base.layers[0].channels,
          x: { ...base.layers[0].channels.x, dtype: 'java.time.Instant' },
        },
      },
      ...(annotation
        ? [
            {
              ...base.layers[0],
              id: 1,
              mark: 'rule',
              channels: {
                x: { ...base.layers[0].channels.x, dtype: 'java.time.Instant' },
              },
              options: { annotation: true },
            },
          ]
        : []),
    ],
    panes: [
      {
        ...base.panes[0],
        layers: annotation ? [0, 1] : [0],
        axes: {
          ...base.panes[0].axes,
          x: { type: 'time', side: null, options },
        },
      },
    ],
  };
  const arena = new MarkArena(value);
  arena.apply({
    type: 'snapshot',
    rows: marks(
      empty
        ? []
        : [
            { id: BigInt(1), x: origin, y: 1 },
            { id: BigInt(2), x: origin + BigInt(10), y: 2 },
            { id: BigInt(3), x: origin + BigInt(20), y: 3 },
            ...(annotation
              ? [{ id: BigInt(4), layer: 1, x: origin + BigInt(1_000_000) }]
              : []),
          ]
    ),
  });
  const backend = { sync: jest.fn(), draw: jest.fn(), dispose: jest.fn() };
  const renderer = new SonarRenderer(value, arena, new KeyIndex(), backend);
  renderer.sync();
  const axis = renderer.axes.get('x');
  if (axis === undefined) throw new Error('Missing fixture axis');
  return { value, arena, renderer, axis, backend };
}

it('follows exact latest coordinates without annotation anchors or GPU range uploads', () => {
  const { arena, renderer, axis, backend } = fixture(
    {
      follow: true,
      window: 'PT0.00000001S',
      window_span: '10',
    },
    true
  );
  expect(axis.automatic.origin).toBe(origin + BigInt(20));
  expect([axis.automatic.min, axis.automatic.max]).toEqual([-10, 0]);
  pauseAxis(axis);
  const frozen = axis.manual;
  arena.apply(
    delta(
      marks([]),
      marks([{ id: BigInt(3), key: 2, x: origin + BigInt(40), y: 3 }])
    )
  );
  renderer.sync();
  expect(axis.manual).toBe(frozen);
  expect(axis.automatic.origin).toBe(origin + BigInt(40));
  const calls = backend.sync.mock.calls.length;
  resumeAxis(axis);
  expect(axis.manual).toBeUndefined();
  expect(axis.automatic.origin).toBe(origin + BigInt(40));
  expect(backend.sync).toHaveBeenCalledTimes(calls);
  arena.apply(delta(marks([]), marks([]), [2]));
  renderer.sync();
  expect(axis.automatic.origin).toBe(origin + BigInt(10));
});

it('initializes a nonfollowing window when an empty source receives its first rows', () => {
  const { arena, renderer, axis } = fixture(
    { window: 'PT1S', window_span: '1000000000' },
    false,
    true
  );
  expect(axis.manual).toBeUndefined();
  arena.apply(delta(marks([{ id: BigInt(1), key: 0, x: origin, y: 1 }])));
  renderer.sync();
  expect(axis.manual).toEqual({
    ...axis.automatic,
    origin,
    min: -1_000_000_000,
    max: 0,
  });
  const frozen = axis.manual;
  arena.apply(
    delta(marks([{ id: BigInt(2), key: 1, x: origin + BigInt(20), y: 2 }]))
  );
  renderer.sync();
  expect(axis.manual).toBe(frozen);
});

it('uses coordinate spans rather than row counts on numeric x and y', () => {
  const { value, arena, backend } = fixture({});
  const numeric: Spec = {
    ...value,
    layers: value.layers.map(layer => ({
      ...layer,
      channels: {
        ...layer.channels,
        x: { ...layer.channels.x, dtype: 'long' },
      },
    })),
    panes: value.panes.map(pane => ({
      ...pane,
      axes: {
        x: {
          type: 'linear',
          side: null,
          options: { follow: true, window: 10, window_span: 10 },
        },
        y: {
          type: 'linear',
          side: null,
          options: { follow: true, window: 2, window_span: 2 },
        },
      },
    })),
  };
  const renderer = new SonarRenderer(numeric, arena, new KeyIndex(), backend);
  renderer.sync();
  expect(renderer.axes.get('x')?.automatic).toMatchObject({
    origin: origin + BigInt(20),
    min: -10,
    max: 0,
  });
  expect(renderer.axes.get('y')?.automatic).toMatchObject({
    origin: 3,
    min: -2,
    max: 0,
  });
  expect(arena.size).toBe(3);
});

it('restores selected windows and paused exact ranges while active views follow future data', () => {
  const { renderer, axis } = fixture({
    follow: true,
    window: 'PT1S',
    window_span: '1000000000',
  });
  resumeAxis(axis, BigInt(5));
  pauseAxis(axis);
  const state = viewState(renderer, 'pan');
  const parsed = parseViewState(JSON.parse(JSON.stringify(state)));
  if (parsed === undefined) throw new Error('Missing parsed view');
  renderer.reset();
  restoreView(renderer, parsed);
  expect(axis.window).toBe(BigInt(5));
  expect(axis.manual).toEqual({ ...axis.automatic, min: -5, max: 0 });
  resumeAxis(axis, 'all');
  const active = viewState(renderer, 'pan');
  expect(active.axes).toEqual({});
  expect(active.streaming?.x.window).toBe('all');
});

it('restores resumed views over an originally nonfollowing configured window', () => {
  const { renderer, axis } = fixture({
    window: 'PT1S',
    window_span: '1000000000',
  });
  expect(axis.manual).toBeDefined();
  resumeAxis(axis, BigInt(10));
  const state = viewState(renderer, 'pan');
  renderer.reset();
  expect(axis.manual).toBeDefined();
  restoreView(renderer, state);
  expect(axis.manual).toBeUndefined();
  expect(axis.following).toBe(true);
  expect(axis.window).toBe(BigInt(10));
});

it('fit shrinks on removed extrema while expand retains historical bounds', () => {
  const { arena, renderer } = fixture({});
  const y = renderer.axes.get('y');
  if (y === undefined) throw new Error('Missing y');
  const before = scaleValue(y.automatic, y.automatic.max);
  arena.apply(delta(marks([]), marks([]), [2]));
  renderer.sync();
  expect(Number(scaleValue(y.automatic, y.automatic.max))).toBeLessThan(
    Number(before)
  );
  const expanded = fixture({});
  const value: Spec = {
    ...expanded.value,
    panes: expanded.value.panes.map(pane => ({
      ...pane,
      axes: {
        ...pane.axes,
        y: { ...pane.axes.y, options: { autorange: 'expand' } },
      },
    })),
  };
  const other = new SonarRenderer(
    value,
    expanded.arena,
    new KeyIndex(),
    expanded.backend
  );
  other.sync();
  const axis = other.axes.get('y');
  if (axis === undefined) throw new Error('Missing expanded y');
  const high = scaleValue(axis.automatic, axis.automatic.max);
  expanded.arena.apply(delta(marks([]), marks([]), [2]));
  other.sync();
  expect(scaleValue(axis.automatic, axis.automatic.max)).toBe(high);
});

it.each([
  { follow: 'yes' },
  { window: 'PT1H' },
  { autorange: 'progressive' },
  { range_buttons: ['PT1H'], range_spans: [] },
  { window: 10, window_span: '10' },
  { window: 1e100, window_span: 1e100 },
  { window: Number.MIN_VALUE, window_span: Number.MIN_VALUE },
])('rejects invalid language-neutral streaming metadata %s', options => {
  expect(() =>
    validateStreaming({ type: 'linear', side: null, options })
  ).toThrow('INVALID_AXIS');
});
