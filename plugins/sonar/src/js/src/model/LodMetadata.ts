import type { Channel, Layer } from '../spec/sonar-spec';
import type { Extent } from '../render/BoundsIndex';

/** Global source metadata remains available while marks are level/range filtered. */
export interface SourceSummary {
  readonly count: number;
  readonly bounds: Readonly<Record<string, readonly [string, string] | null>>;
}

/** Reject incompatible producer-side LOD contracts before starting table subscriptions. */
export function validateLod(layer: Layer, levels: readonly number[]): void {
  const options = layer.options.lod;
  if (options === undefined) return;
  if (
    options === null ||
    typeof options !== 'object' ||
    Array.isArray(options)
  ) {
    throw new Error('INVALID_LOD_METADATA: expected LOD options');
  }
  const { widths, max_raw_rows: limit, algorithm } = options;
  const expected = layer.mark === 'bar' ? 'sum' : 'm4';
  if (
    !['line', 'area', 'bar'].includes(layer.mark) ||
    algorithm !== expected ||
    layer.channels.x?.type === 'cat' ||
    layer.channels.y?.type === 'cat' ||
    typeof limit !== 'number' ||
    !Number.isSafeInteger(limit) ||
    limit < 1 ||
    !Array.isArray(widths) ||
    widths.length === 0
  ) {
    throw new Error('INVALID_LOD_METADATA: invalid reducer or raw budget');
  }
  let previous: number | bigint = 0;
  for (const [index, width] of widths.entries()) {
    if (
      typeof width !== 'string' ||
      width.trim() === '' ||
      !Number.isFinite(Number(width))
    ) {
      throw new Error('INVALID_LOD_METADATA: invalid bucket width');
    }
    let value: number | bigint = Number(width);
    if (layer.channels.x?.type === 'i64') {
      if (
        !/^[1-9][0-9]*$/.test(width) ||
        BigInt(width) > BigInt('9223372036854775807')
      ) {
        throw new Error('INVALID_LOD_METADATA: invalid integer bucket width');
      }
      value = BigInt(width);
    }
    if (value <= previous || !levels.includes(index + 1)) {
      throw new Error(
        'INVALID_LOD_METADATA: unordered widths or missing level'
      );
    }
    previous = value;
  }
  for (const name of ['start', 'end', 'count', 'min', 'max', 'first', 'last']) {
    const channel = layer.channels[`lod:${name}`];
    let prototype = layer.channels.y;
    if (name === 'start' || name === 'end') prototype = layer.channels.x;
    const type = name === 'count' ? 'i64' : prototype?.type;
    if (
      channel === undefined ||
      channel.type !== type ||
      (name !== 'count' && channel.dtype !== prototype?.dtype)
    ) {
      throw new Error(
        'INVALID_LOD_METADATA: missing or incompatible bucket channel'
      );
    }
  }
}

/** Decode the engine's exact scalar strings once per summary update. */
export function sourceSummary(label: string): SourceSummary {
  const value: unknown = JSON.parse(label);
  if (
    value === null ||
    typeof value !== 'object' ||
    !('count' in value) ||
    typeof value.count !== 'number' ||
    !Number.isSafeInteger(value.count) ||
    value.count < 0
  ) {
    throw new Error('INVALID_LOD_METADATA: missing source count');
  }
  const bounds: Record<string, readonly [string, string] | null> = {};
  for (const [name, range] of Object.entries(value)) {
    if (name !== 'count') {
      if (range === null) bounds[name] = null;
      else if (
        Array.isArray(range) &&
        range.length === 2 &&
        range.every(
          part =>
            typeof part === 'string' &&
            part.trim() !== '' &&
            Number.isFinite(Number(part))
        )
      ) {
        bounds[name] = [String(range[0]), String(range[1])];
      } else throw new Error('INVALID_LOD_METADATA: invalid source extent');
    }
  }
  return { count: value.count, bounds };
}

/** Restore exact integer bounds before origin subtraction in the rendering scale. */
export function sourceExtent(
  summary: SourceSummary | undefined,
  name: string,
  channel: Channel
): Extent | undefined {
  const pair = summary?.bounds[name];
  if (pair == null) return undefined;
  if (
    channel.type === 'i64' &&
    pair.some(
      value =>
        !/^-?[0-9]+$/.test(value) ||
        BigInt(value) < BigInt('-9223372036854775807') ||
        BigInt(value) > BigInt('9223372036854775807')
    )
  ) {
    throw new Error('INVALID_LOD_METADATA: invalid integer source extent');
  }
  const [low, high] = pair.map(value =>
    channel.type === 'i64' ? BigInt(value) : Number(value)
  );
  if (low > high) {
    throw new Error('INVALID_LOD_METADATA: reversed source extent');
  }
  return [low, high];
}
