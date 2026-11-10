import type { SonarRenderer } from './SonarRenderer';
import { scaleValue } from './AxisScale';
import { relative } from './values';
import type { LodChoice } from '../model/LodRequests';

/** Choose the finest affordable level, falling back to exact guarded raw views. */
export function lodChoices(
  renderer: SonarRenderer,
  width: number,
  height: number
): readonly LodChoice[] {
  return [...renderer.layers.values()].map(layer => {
    const summary = renderer.keys.source(layer.id);
    const options = layer.options.lod;
    if (
      options === null ||
      typeof options !== 'object' ||
      Array.isArray(options) ||
      summary === undefined
    ) {
      return { layer: layer.id, level: 0 };
    }
    const { widths } = options;
    const limit = options.max_raw_rows;
    if (
      !Array.isArray(widths) ||
      widths.length === 0 ||
      typeof limit !== 'number'
    ) {
      throw new Error(
        'INVALID_LOD_METADATA: missing level widths or raw budget'
      );
    }
    if (summary.count <= limit) return { layer: layer.id, level: 0 };
    const axis = renderer.layerAxis(layer.id, 'x');
    const scale = axis.manual ?? axis.automatic;
    const low = scaleValue(scale, scale.min);
    const high = scaleValue(scale, scale.max);
    const span = relative(high, low);
    const full = summary.bounds.x;
    if (full == null) {
      return { layer: layer.id, level: widths.length };
    }
    const fullSpan =
      layer.channels.x.type === 'i64'
        ? Number(BigInt(full[1]) - BigInt(full[0]))
        : Number(full[1]) - Number(full[0]);
    const estimated =
      summary.count *
      Math.min(1, span / Math.max(fullSpan, span, Number.MIN_VALUE));
    const pixels = renderer.viewport(
      width,
      height,
      renderer.paneLayers.get(layer.id)
    ).width;
    const groups = Math.max(1, renderer.keys.groupEntries(layer.id).length);
    const representatives = options.algorithm === 'm4' ? 4 : 1;
    const buckets = Math.max(1, (pixels * 2) / (groups * representatives));
    const candidate = widths.findIndex(
      bucket => Number(bucket) >= span / buckets
    );
    let level = candidate === -1 ? widths.length : candidate + 1;
    if (estimated * 1.5 <= limit) level = 0;
    if (axis.following === true && axis.manual === undefined) {
      if (axis.window === undefined || axis.window === 'all') {
        return { layer: layer.id, level };
      }
      const coverage =
        typeof high === 'bigint' && typeof low === 'bigint'
          ? (high - low) * BigInt(2)
          : Math.min(Number.MAX_VALUE, span * 2);
      return {
        layer: layer.id,
        level,
        follow: true,
        range: [
          '0',
          String(
            typeof coverage === 'bigint' &&
              coverage > BigInt('9223372036854775807')
              ? BigInt('9223372036854775807')
              : coverage
          ),
        ],
      };
    }
    const bucket = level === 0 ? 0 : Number(widths[level - 1]);
    // Overfetch and quantize to avoid a remote swap for each wheel/follow frame.
    const minimum =
      typeof low === 'bigint'
        ? 1
        : Math.max(Number.MIN_VALUE * 4, Math.abs(low) * Number.EPSILON * 4);
    const quantum = Math.max(span / 4, bucket, minimum);
    if (typeof low === 'bigint' && typeof high === 'bigint') {
      const step = BigInt(Math.max(1, Math.ceil(quantum)));
      const start = (low / step) * step - step * BigInt(2);
      const end = (high / step) * step + step * BigInt(2);
      return {
        layer: layer.id,
        level,
        range: [
          String(
            start < BigInt('-9223372036854775807')
              ? BigInt('-9223372036854775807')
              : start
          ),
          String(
            end > BigInt('9223372036854775807')
              ? BigInt('9223372036854775807')
              : end
          ),
        ],
      };
    }
    return {
      layer: layer.id,
      level,
      range: [
        String(
          Math.max(
            -Number.MAX_VALUE,
            Math.floor(Number(low) / quantum) * quantum - quantum
          )
        ),
        String(
          Math.min(
            Number.MAX_VALUE,
            Math.ceil(Number(high) / quantum) * quantum + quantum
          )
        ),
      ],
    };
  });
}
