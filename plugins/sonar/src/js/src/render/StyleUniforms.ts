import type { Coordinates, DrawGroup, SonarTheme } from './Backend';
import { styleColor, styleNumber } from './StyleScales';
import type { GpuStyles } from './GpuStyles';

const SYMBOLS = ['circle', 'square', 'diamond', 'triangle', 'cross', 'x'];
const DASHES: Readonly<Record<string, readonly [number, number]>> = {
  solid: [0, 0],
  dash: [8, 4],
  dot: [2, 3],
  dashdot: [8, 3],
};

/** Resolve group styles into uniforms; keys changes never rewrite mark geometry. */
export function writeStyleUniforms(
  floats: Float32Array,
  integers: Uint32Array,
  group: DrawGroup,
  coordinates: Coordinates,
  theme: SonarTheme,
  pixelRatio: number,
  resource?: GpuStyles,
  colorSlot = group.palette
): void {
  const { style } = coordinates;
  const id = group.group ?? BigInt(group.palette + 1);
  const slot = group.slots[0] ?? 0;
  const color = style?.group('color', id, slot);
  integers.set(
    [color !== undefined || style?.layer.channels.color !== undefined ? 1 : 0],
    39
  );
  const resolved =
    typeof color === 'string'
      ? styleColor(color, theme)
      : theme.palette[
          style?.automatic('color') === false
            ? 0
            : colorSlot % theme.palette.length
        ];
  const financial = ['ohlc', 'candlestick'].includes(group.mark ?? '');
  floats.set(
    financial && group.grouped !== true && color === undefined
      ? theme.positive ?? resolved
      : resolved,
    20
  );
  floats.set(theme.negative ?? resolved, 52);
  const radius = style?.group('size', id, slot);
  const width = style?.group('line_width', id, slot);
  floats.set(
    [
      (width === undefined
        ? theme.lineWidth
        : styleNumber(width, 'line_width')) * pixelRatio,
      (radius === undefined ? theme.pointRadius : styleNumber(radius, 'size')) *
        pixelRatio,
    ],
    18
  );
  const symbol = style?.group('symbol', id, slot) ?? 'circle';
  const symbolIndex = /^[Mm]/.test(String(symbol))
    ? 6
    : SYMBOLS.indexOf(String(symbol));
  if (symbolIndex < 0) {
    throw new Error(`INVALID_STYLE: unsupported symbol ${symbol}`);
  }
  const dash = style?.group('line_dash', id, slot) ?? 'solid';
  const pattern = DASHES[String(dash)];
  if (pattern === undefined) {
    throw new Error(`INVALID_STYLE: unknown line_dash ${dash}`);
  }
  integers.set([dash === 'dashdot' ? 1 : 0], 38);
  integers.set(
    [
      style?.hasRows === true ? 1 : 0,
      resource?.rampOffset ?? 0,
      style?.stops().length ?? 0,
      symbolIndex,
    ],
    56
  );
  floats.set([...(style?.domains.get('color') ?? [0, 1]), pixelRatio, 0], 60);
  floats.set(style?.numeric('size') ?? [0, 1, 0, -1], 64);
  floats.set(style?.numeric('opacity') ?? [0, 1, 0, -1], 68);
  const opacity = style?.group('opacity', id, slot);
  floats.set(
    [
      opacity === undefined ? 1 : styleNumber(opacity, 'opacity'),
      pattern[0] * pixelRatio,
      pattern[1] * pixelRatio,
      0,
    ],
    72
  );
  if (symbolIndex === 6) {
    if (resource === undefined) {
      throw new Error('SYMBOL_UNAVAILABLE: missing SVG storage');
    }
    integers.set([resource.symbolOffset(String(symbol))], 63);
  }
  integers.set(
    [
      (style?.override('color', id) === true ? 1 : 0) |
        (style?.override('size', id) === true ? 2 : 0) |
        (style?.override('opacity', id) === true ? 4 : 0),
    ],
    75
  );
}
