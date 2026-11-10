import { getOrThrow } from '@deephaven/utils';
import { joinInt64 } from '../model/int64';
import type { KeyIndex } from '../model/KeyIndex';
import type { MarkArena } from '../model/MarkArena';
import type { Layer } from '../spec/sonar-spec';
import {
  channelReader,
  NULL_LONG,
  relative,
  type Scalar,
} from '../render/values';
import { project } from '../render/AxisScale';
import type { AxisState } from '../render/RendererAxes';
import type { TickFormatter } from './ChartController';
import type { ChartAxis } from '../render/SonarRenderer';
import { positionChannels } from '../render/MarkChannels';
import { wallValue } from '../render/CalendarScale';

export interface HitResult {
  readonly pane: string;
  readonly layer: number;
  readonly row: string;
  readonly groupId: string;
  readonly group: Readonly<Record<string, string | null>>;
  readonly values: Readonly<Record<string, string | number | null>>;
  readonly labels: Readonly<Record<string, string>>;
  readonly x: number;
  readonly y: number;
  readonly label: string;
  readonly swatch?: {
    readonly color: string;
    readonly mark: string;
    readonly symbol?: string;
  };
}

/** Text-only templates intentionally cannot inject HTML or execute expressions. */
export function tooltipText(template: string, hit: HitResult): string {
  return template.replace(
    /%\{([^}]+)\}/g,
    (placeholder: string, key: string) => {
      if (key === 'label') return hit.label;
      if (key.startsWith('group.')) return hit.group[key.slice(6)] ?? '';
      return hit.labels[key] ?? placeholder;
    }
  );
}

/** Resolve a typed slot's screen position without rounding exact int64 origins. */
export function normalized(value: Scalar, axis: AxisState): number {
  const scale = axis.manual ?? axis.automatic;
  const scalar =
    scale.type === 'category'
      ? axis.positions.get(BigInt(value)) ?? NaN
      : value;
  const offset = project(
    relative(scalar, scale.origin),
    scale.origin,
    scale.type
  );
  return (offset - scale.min) / (scale.max - scale.min);
}

/** Decode one live row only after picking; dictionaries retain strings and exact integers. */
export function hitValues(
  slot: number,
  layer: Layer,
  arena: MarkArena,
  keys: KeyIndex,
  axes: Map<string, AxisState>,
  chartAxes: readonly ChartAxis[],
  format: TickFormatter,
  pane = 'p0'
): HitResult | undefined {
  if (arena.active[slot] !== 1) return undefined;
  const id = BigInt(getOrThrow(arena.columns, 'GroupId')[slot]);
  const descriptor = keys.group(layer.id, id);
  const group = Object.fromEntries(
    layer.by.map((name, i) => [name, descriptor?.by[i] ?? null])
  );
  const values: Record<string, string | number | null> = {};
  const labels: Record<string, string> = {};
  const level = Number(getOrThrow(arena.columns, 'Lod')[slot]);
  if (level > 0) {
    values.lod = level;
    labels.lod = String(level);
  }
  for (const [name, channel] of Object.entries(layer.channels).filter(
    ([key]) =>
      !key.startsWith('wall:') && (level > 0 || !key.startsWith('lod:'))
  )) {
    let raw = channelReader(
      arena,
      layer.channels[`wall:${name}`] ?? channel
    )(slot);
    if (name === 'lod:start' || name === 'lod:end') {
      const axis = getOrThrow(axes, layer.x_axis);
      raw = wallValue(axis.manual ?? axis.automatic, raw);
    }
    let dimension = `@${name}`;
    if (name === 'x') dimension = layer.x_axis;
    else if (name === 'y') dimension = layer.y_axis;
    let value: string | number | null =
      typeof raw === 'bigint' ? raw.toString() : raw;
    if (
      raw === NULL_LONG ||
      (typeof raw === 'number' && !Number.isFinite(raw))
    ) {
      value = null;
    } else if (channel.type === 'cat') {
      value = keys.category(layer.id, dimension, BigInt(raw))?.label ?? null;
    }
    let key = name;
    if (name.startsWith('hover:')) key = name.slice(6);
    else if (name.startsWith('lod:')) key = `bucket_${name.slice(4)}`;
    values[key] = value;
    const axis = chartAxes.find(a => a.id === dimension);
    labels[key] = value === null ? '' : String(value);
    if (value !== null && axis !== undefined && channel.type !== 'cat') {
      labels[key] = format(axis, raw);
    }
    if (
      value !== null &&
      axis === undefined &&
      channel.type !== 'cat' &&
      chartAxes[0] !== undefined
    ) {
      const base = chartAxes[0];
      labels[key] = format(
        {
          ...base,
          options: {},
          scale: {
            ...base.scale,
            type: /Instant|ZonedDateTime|LocalDate|LocalTime/.test(
              channel.dtype
            )
              ? 'time'
              : 'linear',
            dtype: channel.dtype,
          },
        },
        raw
      );
    }
  }
  const channels = positionChannels(layer);
  const x =
    channels.x === undefined
      ? 0.5
      : normalized(
          channelReader(arena, channels.x)(slot),
          getOrThrow(axes, layer.x_axis)
        );
  const y =
    channels.y === undefined
      ? 0.5
      : normalized(
          channelReader(arena, channels.y)(slot),
          getOrThrow(axes, layer.y_axis)
        );
  if (!Number.isFinite(x + y)) return undefined;
  return {
    pane,
    layer: layer.id,
    row: joinInt64(
      Number(getOrThrow(arena.columns, 'RowIdHi')[slot]),
      Number(getOrThrow(arena.columns, 'RowIdLo')[slot])
    ).toString(),
    groupId: id.toString(),
    group,
    values,
    labels,
    x,
    y,
    label:
      descriptor?.label === undefined || descriptor.label === ''
        ? `Layer ${layer.id + 1}`
        : descriptor.label,
  };
}
