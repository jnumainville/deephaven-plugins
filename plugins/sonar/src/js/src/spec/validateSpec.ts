import Ajv from 'ajv/dist/2020';
import schema from './sonar-spec.json';
import type { Spec, Channel, Axis } from './sonar-spec';
import { validateStreaming } from '../render/StreamingAxis';
import { axisType } from '../render/AxisScale';
import { validateLod } from '../model/LodMetadata';

const validate = new Ajv({ strict: true }).compile<Spec>(schema);

/** Require a named calendar and separate exact raw slots for every positional endpoint. */
function validateCalendar(
  axis: Axis,
  channels: Record<string, Channel>,
  dimension: 'x' | 'y'
): void {
  const { calendar, session_shading: shading } = axis.options;
  if (
    (shading != null && typeof shading !== 'boolean') ||
    (shading === true && calendar == null)
  ) {
    throw new Error(
      'INVALID_CALENDAR: session_shading requires a calendar and boolean'
    );
  }
  if (calendar == null) return;
  if (
    typeof calendar !== 'string' ||
    calendar.length === 0 ||
    !['auto', 'time'].includes(axis.type)
  ) {
    throw new Error(
      'INVALID_CALENDAR: named calendars require absolute time coordinates'
    );
  }
  const names =
    dimension === 'x'
      ? ['x', 'x2']
      : ['y', 'y2', 'open', 'high', 'low', 'close'];
  for (const name of names) {
    const channel = channels[name];
    if (channel !== undefined) {
      const raw = channels[`wall:${name}`];
      if (
        axisType(axis, channel) !== 'time' ||
        channel.type !== 'i64' ||
        !/^(java.time.Instant|java.time.ZonedDateTime)$/.test(channel.dtype) ||
        raw === undefined ||
        raw.type !== 'i64' ||
        raw.dtype !== channel.dtype ||
        raw.slot === channel.slot
      ) {
        throw new Error(
          'INVALID_CALENDAR: missing or incompatible raw wall-clock channel'
        );
      }
    }
  }
}

/** Validate the generated wire shape and structural identities before subscribing. */
export function validateSpec(value: unknown): Spec {
  if (!validate(value)) {
    throw new Error(`INVALID_SPEC: ${JSON.stringify(validate.errors)}`);
  }
  const layers = new Map(value.layers.map(layer => [layer.id, layer]));
  const panes = new Map(value.panes.map(pane => [pane.id, pane]));
  if (
    layers.size !== value.layers.length ||
    panes.size !== value.panes.length
  ) {
    throw new Error('INVALID_SPEC: duplicate pane or layer identities');
  }
  const placed = new Set<number>();
  for (const pane of value.panes) {
    Object.values(pane.axes).forEach(validateStreaming);
    for (const id of pane.layers) {
      const layer = layers.get(id);
      if (
        layer === undefined ||
        placed.has(id) ||
        pane.axes[layer.x_axis] === undefined ||
        pane.axes[layer.y_axis] === undefined
      ) {
        throw new Error(
          'INVALID_SPEC: invalid layer placement or axis reference'
        );
      }
      placed.add(id);
      for (const dimension of ['x', 'y'] as const) {
        const axis = pane.axes[dimension === 'x' ? layer.x_axis : layer.y_axis];
        validateCalendar(axis, layer.channels, dimension);
      }
    }
  }
  if (placed.size !== layers.size) {
    throw new Error('INVALID_SPEC: unplaced layer');
  }
  const visited = new Set<string>();
  /** Walk the layout tree and require each declared pane exactly once. */
  function visit(node: Spec['layout']): void {
    if (node.kind === 'pane') {
      if (
        node.pane === null ||
        !panes.has(node.pane) ||
        visited.has(node.pane) ||
        node.children.length > 0 ||
        node.weights.length > 0
      ) {
        throw new Error('INVALID_SPEC: invalid pane leaf');
      }
      visited.add(node.pane);
    } else {
      if (
        node.pane !== null ||
        node.children.length === 0 ||
        (node.weights.length > 0 &&
          (node.weights.length !== node.children.length ||
            node.weights.some(weight => weight <= 0)))
      ) {
        throw new Error('INVALID_SPEC: invalid layout branch');
      }
      node.children.forEach(visit);
    }
  }
  visit(value.layout);
  if (
    visited.size !== panes.size ||
    !value.levels.includes(0) ||
    new Set(value.levels).size !== value.levels.length ||
    value.levels.some(level => level < 0 || level > 2147483647)
  ) {
    throw new Error('INVALID_SPEC: invalid layout coverage or levels');
  }
  const prefixes = { f64: 'F', i64: 'I', cat: 'C' };
  for (const layer of value.layers) {
    validateLod(layer, value.levels);
    if (
      !layer.mark ||
      Object.keys(layer.channels).length === 0 ||
      layer.by.length !== layer.by_types.length
    ) {
      throw new Error('INVALID_SPEC: invalid mark, channels or grouping');
    }
    const slots = new Map<string, Channel>();
    for (const channel of Object.values(layer.channels)) {
      const previous = slots.get(channel.slot);
      if (
        !new RegExp(`^${prefixes[channel.type]}(0|[1-9][0-9]*)$`).test(
          channel.slot
        ) ||
        (previous !== undefined &&
          (previous.column !== channel.column ||
            previous.type !== channel.type ||
            previous.dtype !== channel.dtype))
      ) {
        throw new Error('INVALID_SPEC: invalid or conflicting channel slot');
      }
      slots.set(channel.slot, channel);
    }
  }
  return value;
}
