/** @jest-environment node */
import { Selection } from '../render/Selection';
import { MarkArena } from '../model/MarkArena';
import { SonarRenderer } from '../render/SonarRenderer';
import { KeyIndex } from '../model/KeyIndex';
import { renderCadence } from '../chart/RenderCadence';
import { parseViewState, restoreView, viewState } from '../chart/ViewState';
import { delta, marks, spec } from './fixtures';

it('keeps selection on exact semantic identities, not recycled physical keys or slots', () => {
  const arena = new MarkArena(spec());
  const id = BigInt('9223372036854775807');
  arena.apply({ type: 'snapshot', rows: marks([{ id }, { id: BigInt(2) }]) });
  const selection = new Selection();
  selection.set(arena, [0]);
  arena.apply(delta(marks([]), marks([{ id, key: 0, y: 9 }])));
  selection.refresh(arena);
  expect([...(selection.slots ?? [])]).toEqual([0]);
  arena.apply(delta(marks([{ id: BigInt(3), key: 8 }]), marks([]), [0]));
  selection.refresh(arena);
  expect([...(selection.slots ?? [])]).toEqual([]);
  expect(arena.getSlot(0, BigInt(3))).toBe(0);
  selection.clear();
  expect(selection.slots).toBeUndefined();
});

it('roundtrips manual view state without retaining payloads and rejects malformed state', () => {
  const value = spec();
  const arena = new MarkArena(value);
  arena.apply({ type: 'snapshot', rows: marks([{ id: BigInt(1) }]) });
  const renderer = new SonarRenderer(value, arena, new KeyIndex(), {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  });
  renderer.sync();
  renderer.navigate(0.5, 0.5, 0.5);
  renderer.hidden.add('0/0/7');
  const state = viewState(renderer, 'zoom');
  renderer.reset();
  renderer.hidden.clear();
  const parsed = parseViewState(JSON.parse(JSON.stringify(state)));
  expect(parsed).toEqual(state);
  if (parsed === undefined) throw new Error('Missing view state');
  restoreView(renderer, parsed);
  expect(viewState(renderer, 'zoom')).toEqual(state);
  expect(() => parseViewState({ axes: {}, hidden: [4], mode: 'pan' })).toThrow(
    'INVALID_VIEW_STATE'
  );
  expect(() =>
    restoreView(renderer, {
      ...state,
      axes: { x: { origin: 0, min: 2, max: 1 } },
    })
  ).toThrow('INVALID_VIEW_STATE');
});

it.each([0, -1, NaN, Infinity, '10', true])(
  'rejects invalid max_fps=%s',
  maxFps => {
    expect(() => renderCadence({ max_fps: maxFps })).toThrow('INVALID_OPTION');
  }
);

it.each([
  'interval:0ms',
  'interval:-1ms',
  'interval:1.2ms',
  'interval:2147483648ms',
  'sometimes',
  true,
])('rejects invalid render_on=%s', renderOn => {
  expect(() => renderCadence({ render_on: renderOn })).toThrow(
    'INVALID_OPTION'
  );
});

it('separates input frame caps from data tick coalescing', () => {
  expect(renderCadence({})).toEqual({ frame: 0, tick: 0 });
  expect(renderCadence({ max_fps: 10, render_on: 'interval:250ms' })).toEqual({
    frame: 100,
    tick: 250,
  });
});

it('preserves arbitrary named axes rather than treating names as object prototype fields', () => {
  const parsed = parseViewState(
    JSON.parse(
      '{"axes":{"__proto__":{"origin":0,"min":1,"max":2}},"hidden":[],"mode":"pan"}'
    )
  );
  expect(Object.prototype.hasOwnProperty.call(parsed?.axes, '__proto__')).toBe(
    true
  );
});
