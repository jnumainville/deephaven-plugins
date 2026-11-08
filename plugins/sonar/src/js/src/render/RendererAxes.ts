import { getOrThrow } from '@deephaven/utils';
import type { MarkArena } from '../model/MarkArena';
import type { Axis, Channel, Spec } from '../spec/sonar-spec';
import { BoundsIndex } from './BoundsIndex';
import { axisType, makeScale, type AxisScale } from './AxisScale';
import {
  positionChannels,
  RENDERED_MARKS,
  validateMarkChannels,
} from './MarkChannels';

/** Persist independent channel bounds and category positions for one named axis. */
export interface AxisState {
  readonly definition: Axis;
  readonly dimension: 'x' | 'y';
  readonly channel: Channel;
  readonly layers: { layer: number; channel: Channel; bounds: BoundsIndex }[];
  positions: ReadonlyMap<bigint, number>;
  labels: readonly string[];
  automatic: AxisScale;
  manual?: AxisScale;
}

/** Bind every positional endpoint to its named axis, including price extrema. */
export function rendererAxes(
  spec: Spec,
  arena: MarkArena
): Map<string, AxisState> {
  const axes = new Map<string, AxisState>();
  const definitions = new Map(Object.entries(spec.panes[0].axes));
  for (const layer of spec.layers) {
    if (!RENDERED_MARKS.has(layer.mark)) {
      throw new Error(`UNSUPPORTED_MARK: ${layer.mark}`);
    }
    validateMarkChannels(layer);
    for (const dimension of ['x', 'y'] as const) {
      const channel = positionChannels(layer)[dimension];
      if (channel === undefined) {
        if (layer.mark === 'rule') continue;
        throw new Error(`MISSING_CHANNEL: ${dimension}`);
      }
      const id = dimension === 'x' ? layer.x_axis : layer.y_axis;
      const definition = getOrThrow(definitions, id);
      if (
        (axisType(definition, channel) === 'category') !==
        (channel.type === 'cat')
      ) {
        throw new Error(
          `AXIS_TYPE_MISMATCH: ${id} needs a compatible category channel`
        );
      }
      const existing = axes.get(id);
      if (
        existing !== undefined &&
        (existing.dimension !== dimension ||
          axisType(existing.definition, existing.channel) !==
            axisType(definition, channel))
      ) {
        throw new Error(`AXIS_TYPE_MISMATCH: ${id}`);
      }
      const state: AxisState = existing ?? {
        definition,
        dimension,
        channel,
        layers: [],
        positions: new Map(),
        labels: [],
        automatic: makeScale(definition, channel),
      };
      const names = dimension === 'x' ? ['x2'] : ['y2', 'open', 'low', 'close'];
      for (const endpoint of [
        channel,
        ...names.map(name => layer.channels[name]),
      ]) {
        if (endpoint === undefined) continue;
        if (
          (endpoint.type === 'cat') !== (channel.type === 'cat') ||
          axisType({ ...definition, type: 'auto' }, endpoint) !==
            axisType({ ...definition, type: 'auto' }, channel)
        ) {
          throw new Error(
            `AXIS_TYPE_MISMATCH: ${endpoint.column} must match ${dimension}`
          );
        }
        state.layers.push({
          layer: layer.id,
          channel: endpoint,
          bounds: new BoundsIndex(
            arena,
            layer.id,
            endpoint,
            definition.type === 'log'
          ),
        });
      }
      axes.set(id, state);
    }
  }
  for (const layer of spec.layers) {
    for (const dimension of ['x', 'y'] as const) {
      const id = dimension === 'x' ? layer.x_axis : layer.y_axis;
      if (axes.has(id)) continue;
      const channel: Channel = {
        column: '',
        slot: '',
        type: 'f64',
        dtype: 'double',
      };
      const definition = getOrThrow(definitions, id);
      axes.set(id, {
        definition,
        dimension,
        channel,
        layers: [],
        positions: new Map(),
        labels: [],
        automatic: makeScale(definition, channel),
      });
    }
  }
  return axes;
}
