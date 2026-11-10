import type { Color, SonarTheme } from './Backend';
import type { Json } from '../spec/sonar-spec';

export const COLOR_SCALES: Readonly<Record<string, readonly string[]>> = {
  viridis: ['#440154', '#3b528b', '#21918c', '#5ec962', '#fde725'],
  plasma: ['#0d0887', '#7e03a8', '#cc4778', '#f89540', '#f0f921'],
  rdbu: ['#b2182b', '#ef8a62', '#f7f7f7', '#67a9cf', '#2166ac'],
};
const resolvedColors = new WeakMap<object, Map<string, Color>>();

/** Decode portable test colors; the browser boundary resolves the full CSS grammar. */
export function styleColor(value: string, theme: SonarTheme): Color {
  if (theme.resolveColor !== undefined) {
    let colors = resolvedColors.get(theme.resolveColor);
    if (colors === undefined) {
      colors = new Map();
      resolvedColors.set(theme.resolveColor, colors);
    }
    const cached = colors.get(value);
    if (cached !== undefined) return cached;
    const color = theme.resolveColor(value);
    colors.set(value, color);
    return color;
  }
  const names: Record<string, string> = {
    red: '#ff0000',
    blue: '#0000ff',
    green: '#008000',
    black: '#000000',
    white: '#ffffff',
    orange: '#ffa500',
    yellow: '#ffff00',
    pink: '#ffc0cb',
    transparent: '#00000000',
  };
  const text = names[value.toLowerCase()] ?? value;
  if (!/^#(?:[0-9a-f]{3,4}|[0-9a-f]{6}|[0-9a-f]{8})$/i.test(text)) {
    throw new Error(`INVALID_STYLE: cannot resolve CSS color ${value}`);
  }
  let hex = text.slice(1);
  if (hex.length < 5) hex = [...hex].map(c => c + c).join('');
  if (hex.length === 6) hex += 'ff';
  const component = (i: number): number =>
    parseInt(hex.slice(i, i + 2), 16) / 255;
  return [component(0), component(2), component(4), component(6)];
}

/** Resolve a named or explicit color ramp without a fixed stop-count restriction. */
export function colorStops(value: Json | undefined): readonly string[] {
  if (value === undefined || value === null) return COLOR_SCALES.viridis;
  if (typeof value === 'string' && COLOR_SCALES[value] !== undefined) {
    return COLOR_SCALES[value];
  }
  if (
    Array.isArray(value) &&
    value.length >= 2 &&
    value.every(v => typeof v === 'string')
  ) {
    return value;
  }
  throw new Error(
    'INVALID_STYLE: color_scale requires viridis, plasma, rdbu or CSS stops'
  );
}

/** Sample evenly spaced CSS stops with the shader's clamped linear interpolation. */
export function rampColor(
  stops: readonly string[],
  fraction: number,
  theme: SonarTheme
): Color {
  const position = Math.max(0, Math.min(1, fraction)) * (stops.length - 1);
  const index = Math.min(Math.floor(position), stops.length - 2);
  const start = styleColor(stops[index], theme);
  const end = styleColor(stops[index + 1], theme);
  const t = position - index;
  return [
    start[0] + (end[0] - start[0]) * t,
    start[1] + (end[1] - start[1]) * t,
    start[2] + (end[2] - start[2]) * t,
    start[3] + (end[3] - start[3]) * t,
  ];
}

/** Stable group/category colors survive table order, filtering and model reloads. */
export function paletteIndex(id: bigint, length: number): number {
  return Number(BigInt.asUintN(64, id - BigInt(1)) % BigInt(length));
}

/** Preserve explicit mapped zeroes while rejecting invalid sizes and opacities. */
export function styleNumber(value: unknown, channel: string): number {
  if (
    typeof value !== 'number' ||
    !Number.isFinite(value) ||
    value < 0 ||
    (channel === 'opacity' && value > 1)
  ) {
    throw new Error(
      `INVALID_STYLE: ${channel} requires a finite nonnegative number${
        channel === 'opacity' ? ' <= 1' : ''
      }`
    );
  }
  return value;
}
