import type { MarkArena, ArenaChanges } from '../model/MarkArena';
import type { Channel, Layer } from '../spec/sonar-spec';
import { channelReader, NULL_LONG, relative, type Scalar } from './values';

export const RENDERED_MARKS = new Set([
  'line',
  'scatter',
  'bar',
  'area',
  'rect',
  'heatmap',
  'histogram',
  'ohlc',
  'candlestick',
  'rule',
  'band',
  'text',
]);

/** Reject incomplete mark contracts rather than aliasing a missing endpoint. */
export function validateMarkChannels(layer: Layer): void {
  const required: Record<string, readonly string[]> = {
    line: ['x', 'y'],
    scatter: ['x', 'y'],
    area: ['x', 'y', 'y2'],
    rect: ['x', 'y', 'x2', 'y2'],
    band: ['y', 'y2'],
    text: ['x', 'y', 'text'],
    histogram: ['x', 'y', 'x2', 'y2'],
    heatmap: ['x', 'y', 'color'],
    ohlc: ['x', 'open', 'high', 'low', 'close'],
    candlestick: ['x', 'open', 'high', 'low', 'close'],
    bar: ['x', 'y', layer.channels.y?.type === 'cat' ? 'x2' : 'y2'],
  };
  for (const name of required[layer.mark] ?? []) {
    if (layer.channels[name] === undefined) {
      throw new Error(`MISSING_CHANNEL: ${layer.mark} requires ${name}`);
    }
  }
  if (
    layer.mark === 'text' &&
    (layer.channels.text?.type !== 'cat' ||
      layer.channels.text?.dtype !== 'java.lang.String' ||
      typeof (layer.options.font_size ?? 12) !== 'number' ||
      !Number.isFinite(layer.options.font_size ?? 12) ||
      Number(layer.options.font_size ?? 12) <= 0)
  ) {
    throw new Error(
      'INVALID_ANNOTATION: text requires strings and positive font_size'
    );
  }
  if (
    layer.mark === 'rule' &&
    layer.channels.x === undefined &&
    layer.channels.y === undefined
  ) {
    throw new Error('MISSING_CHANNEL: rule requires x or y');
  }
  if (
    ['line', 'area'].includes(layer.mark) &&
    !['linear', 'hv', 'vh', 'hvh', 'spline'].includes(
      String(layer.options.line_shape ?? 'linear')
    )
  ) {
    throw new Error('INVALID_OPTION: Unknown line_shape');
  }
}

/** Resolve positional channels without inventing a y column for price marks. */
export function positionChannels(layer: Layer): { x?: Channel; y?: Channel } {
  return {
    x: layer.channels.x,
    y: layer.channels.y ?? layer.channels.high,
  };
}

/** Find a conservative cell width, retaining nearby integer precision before conversion. */
export function cellSpacing(
  arena: MarkArena,
  layer: Layer,
  channel: Channel
): number {
  if (channel.type === 'cat') return 1;
  const read = channelReader(arena, channel);
  const values = new Set<Scalar>();
  for (const id of arena.groupIds()) {
    const [layerText, level, group] = id.split('/');
    if (Number(layerText) !== layer.id) continue;
    for (const slot of arena.groupSlots(
      layer.id,
      BigInt(group),
      Number(level)
    )) {
      const value = read(slot);
      if (
        value !== NULL_LONG &&
        (typeof value === 'bigint' || Number.isFinite(value))
      ) {
        values.add(value);
      }
    }
  }
  const sorted = [...values].sort((a, b) => (a < b ? -1 : Number(a > b)));
  let width = Infinity;
  for (let i = 1; i < sorted.length; i += 1) {
    width = Math.min(width, relative(sorted[i], sorted[i - 1]));
  }
  return Number.isFinite(width) ? width : 1;
}

/** Filter gaps only when requested; default paths keep nulls as explicit breaks. */
export function connectedSlots(
  arena: MarkArena,
  layer: Layer,
  slots: readonly number[]
): readonly number[] {
  if (layer.options.connect_gaps !== true) return slots;
  const { x, y } = positionChannels(layer);
  if (x === undefined || y === undefined) {
    throw new Error('MISSING_CHANNEL: line');
  }

  const readX = channelReader(arena, x);
  const readY = channelReader(arena, y);
  return slots.filter(slot =>
    [readX(slot), readY(slot)].every(
      value =>
        value !== NULL_LONG &&
        (typeof value === 'bigint' || Number.isFinite(value))
    )
  );
}

/** Cache inferred cell dimensions; value-only ticks never rescan coordinate spacing. */
export class MarkSpacing {
  private readonly dimensions = new Map<number, readonly [number, number]>();

  /** Compute spacing only for marks that need cells and changed position columns. */
  forLayer(
    arena: MarkArena,
    layer: Layer,
    changes: ArenaChanges
  ): readonly [number, number] {
    if (!['bar', 'heatmap', 'ohlc', 'candlestick'].includes(layer.mark)) {
      return [1, 1];
    }
    const { x, y } = positionChannels(layer);
    if (x === undefined || y === undefined) {
      throw new Error('MISSING_CHANNEL: cell');
    }
    const cached = this.dimensions.get(layer.id);
    let positional = [x];
    if (layer.mark === 'bar' && y.type === 'cat') positional = [y];
    if (layer.mark === 'heatmap') positional = [x, y];
    const dirty = positional.some(channel =>
      channel.type === 'i64'
        ? changes.columns.has(`${channel.slot}Hi`) ||
          changes.columns.has(`${channel.slot}Lo`)
        : changes.columns.has(channel.slot)
    );
    const membership = [...changes.groups].some(
      id => Number(id.split('/')[0]) === layer.id
    );
    if (cached !== undefined && !dirty && !membership && !changes.resized) {
      return cached;
    }
    const result: readonly [number, number] = [
      layer.mark === 'bar' && y.type === 'cat'
        ? 1
        : cellSpacing(arena, layer, x),
      layer.mark === 'heatmap' || (layer.mark === 'bar' && y.type === 'cat')
        ? cellSpacing(arena, layer, y)
        : 1,
    ];
    this.dimensions.set(layer.id, result);
    return result;
  }
}
