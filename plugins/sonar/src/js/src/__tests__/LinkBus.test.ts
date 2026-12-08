/** @jest-environment node */
import { joinLink, parseLink } from '../link/LinkBus';
import { ChartLink } from '../chart/ChartLink';
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { SonarRenderer } from '../render/SonarRenderer';
import { scaleValue } from '../render/AxisScale';
import { keys, marks, spec } from './fixtures';

/** Build a synced renderer over the golden spec with a few x positions. */
function figure() {
  const value = spec();
  const arena = new MarkArena(value);
  const index = new KeyIndex();
  const renderer = new SonarRenderer(value, arena, index, {
    sync: jest.fn(),
    draw: jest.fn(),
    dispose: jest.fn(),
  });
  index.apply({ type: 'snapshot', rows: keys([{ id: BigInt(7) }]) });
  arena.apply({
    type: 'snapshot',
    rows: marks([
      { id: BigInt(1), x: BigInt(1_000) },
      { id: BigInt(2), x: BigInt(9_000) },
    ]),
  });
  renderer.sync();
  return renderer;
}

/** Join a figure to a link group; the returned spy counts post-apply relayouts. */
function linked(renderer: SonarRenderer, name: string) {
  const applied = jest.fn();
  const link = new ChartLink(
    { name, axes: ['x'], hover: true },
    ['0'],
    () => renderer,
    () => undefined,
    applied
  );
  return { link, applied };
}

/** Exact visible x bounds, independent of the scale's rebased origin. */
function xRange(renderer: SonarRenderer) {
  const axis = renderer.axesNamed('x')[0];
  const scale = axis.manual ?? axis.automatic;
  return [scaleValue(scale, scale.min), scaleValue(scale, scale.max)];
}

it('normalizes link names and rejects unsupported sync features', () => {
  expect(parseLink('a')).toEqual({ name: 'a', axes: ['x'], hover: true });
  expect(parseLink({ name: 'a', axes: ['x', 'y'], hover: false })).toEqual({
    name: 'a',
    axes: ['x', 'y'],
    hover: false,
  });
  expect(() => parseLink('')).toThrow('INVALID_OPTION');
  expect(() => parseLink({ name: 'a', axes: ['x', 'x'] })).toThrow(
    'INVALID_OPTION'
  );
  expect(() => parseLink({ name: 'a', selection: true })).toThrow(
    'UNSUPPORTED_OPTION'
  );
});

it('delivers to other members only and retains manual ranges for late joiners', () => {
  const first = jest.fn();
  const second = jest.fn();
  const a = joinLink('bus', first);
  const b = joinLink('bus', second);
  a.publish({ kind: 'range', axes: { x: { min: 1, max: 2 } } });
  expect(first).not.toHaveBeenCalled();
  expect(second).toHaveBeenCalledTimes(1);
  expect(joinLink('bus', jest.fn()).retained().get('x')).toEqual({
    min: 1,
    max: 2,
  });
  b.publish({ kind: 'range', axes: { x: 'auto' } });
  expect(a.retained().has('x')).toBe(false);
});

it('mirrors the leader range exactly without echoing or touching other groups', () => {
  const a = figure();
  const b = figure();
  const c = figure();
  const left = linked(a, 'pair');
  const right = linked(b, 'pair');
  const other = linked(c, 'other');
  [left, right, other].forEach(({ link }) => link.frame());
  const untouched = xRange(c);

  a.navigate(0.5, 0.5, 0.5, 0, 0, 'x');
  left.link.lead();
  left.link.frame();
  right.link.frame();
  other.link.frame();

  expect(xRange(b)).toEqual(xRange(a));
  expect(right.applied).toHaveBeenCalledTimes(1);
  expect(xRange(c)).toEqual(untouched);

  // The follower recorded the applied range, so its next frame publishes nothing.
  const before = xRange(a);
  right.link.frame();
  left.link.frame();
  expect(left.applied).not.toHaveBeenCalled();
  expect(xRange(a)).toEqual(before);

  a.reset();
  left.link.frame();
  right.link.frame();
  expect(b.axesNamed('x')[0].manual).toBeUndefined();
  [left, right, other].forEach(({ link }) => link.close());
});
