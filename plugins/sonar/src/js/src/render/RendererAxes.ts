import { getOrThrow } from '@deephaven/utils';
import type { MarkArena } from '../model/MarkArena';
import type { Axis, Channel, Layout, Spec } from '../spec/sonar-spec';
import { paneAxisKey } from './PaneLayout';
import { BoundsIndex } from './BoundsIndex';
import { axisType, makeScale, type AxisScale } from './AxisScale';
import type { Extent } from './BoundsIndex';
import type { CalendarScale } from './CalendarScale';
import {
  windowSpan,
  validateStreaming,
  type WindowSpan,
} from './StreamingAxis';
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
  liveExtent?: Extent;
  fitted?: AxisScale;
  expanded?: AxisScale;
  following?: boolean;
  window?: WindowSpan;
  liveInitialized?: boolean;
  calendar?: CalendarScale;
}

/** Bind every positional endpoint to its named axis, including price extrema. */
export function rendererAxes(
  spec: Spec,
  arena: MarkArena
): Map<string, AxisState> {
  const axes = new Map<string, AxisState>();
  const owners = new Map(
    spec.panes.flatMap(pane => pane.layers.map(id => [id, pane] as const))
  );
  for (const layer of spec.layers) {
    const pane = getOrThrow(owners, layer.id);
    const definitions = new Map(Object.entries(pane.axes));
    if (!RENDERED_MARKS.has(layer.mark)) {
      throw new Error(`UNSUPPORTED_MARK: ${layer.mark}`);
    }
    validateMarkChannels(layer);
    for (const dimension of ['x', 'y'] as const) {
      const channel = positionChannels(layer)[dimension];
      if (channel === undefined) {
        if (layer.mark === 'rule' || layer.mark === 'band') continue;
        throw new Error(`MISSING_CHANNEL: ${dimension}`);
      }
      const id = dimension === 'x' ? layer.x_axis : layer.y_axis;
      const definition = getOrThrow(definitions, id);
      validateStreaming({ ...definition, type: axisType(definition, channel) });
      if (
        (axisType(definition, channel) === 'category') !==
        (channel.type === 'cat')
      ) {
        throw new Error(
          `AXIS_TYPE_MISMATCH: ${id} needs a compatible category channel`
        );
      }
      const key = paneAxisKey(spec, pane.id, id);
      const existing = axes.get(key);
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
        following: definition.options.follow === true,
        window:
          definition.options.window_span === undefined
            ? undefined
            : windowSpan(definition.options.window_span),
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
      axes.set(key, state);
    }
  }
  for (const layer of spec.layers) {
    const pane = getOrThrow(owners, layer.id);
    const definitions = new Map(Object.entries(pane.axes));
    for (const dimension of ['x', 'y'] as const) {
      const id = dimension === 'x' ? layer.x_axis : layer.y_axis;
      const key = paneAxisKey(spec, pane.id, id);
      if (axes.has(key)) continue;
      const channel: Channel = {
        column: '',
        slot: '',
        type: 'f64',
        dtype: 'double',
      };
      const definition = getOrThrow(definitions, id);
      axes.set(key, {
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
  /** Alias compatible shared axes to one state, unioning their source bounds once. */
  const share = (node: Layout): string[] => {
    if (node.kind === 'pane') return node.pane === null ? [] : [node.pane];
    const descendants = node.children.flatMap(share);
    for (const dimension of ['x', 'y'] as const) {
      if (!(dimension === 'x' ? node.share_x : node.share_y)) continue;
      const peers = new Map<string, AxisState>();
      for (const paneId of descendants) {
        const pane = spec.panes.find(value => value.id === paneId);
        if (pane === undefined) throw new Error('INVALID_LAYOUT: missing pane');
        for (const name of Object.keys(pane.axes)) {
          const key = paneAxisKey(spec, pane.id, name);
          const axis = axes.get(key);
          if (axis === undefined || axis.dimension !== dimension) continue;
          const signature = JSON.stringify([
            name,
            axisType(axis.definition, axis.channel),
            axis.channel.type,
            axis.channel.dtype,
            axis.definition.options.calendar ?? null,
            axis.definition.options.range ?? null,
            axis.definition.options.follow ?? false,
            axis.definition.options.window_span ?? null,
            axis.definition.options.range_spans ?? null,
            axis.definition.options.autorange ?? 'fit',
          ]);
          const peer = peers.get(signature);
          if (peer === undefined) {
            peers.set(signature, axis);
          } else if (peer !== axis) {
            peer.layers.push(...axis.layers);
            for (const [id, state] of axes) {
              if (state === axis) axes.set(id, peer);
            }
          }
        }
      }
    }
    return descendants;
  };
  share(spec.layout);
  for (const axis of new Set(axes.values())) {
    if (
      (axis.definition.options.follow === true ||
        axis.definition.options.window != null ||
        axis.definition.options.range_buttons != null) &&
      !axis.layers.some(source =>
        spec.layers.some(
          layer =>
            layer.id === source.layer && layer.options.annotation !== true
        )
      )
    ) {
      throw new Error(
        'INVALID_AXIS: streaming requires a nonannotation coordinate source'
      );
    }
  }
  return axes;
}
