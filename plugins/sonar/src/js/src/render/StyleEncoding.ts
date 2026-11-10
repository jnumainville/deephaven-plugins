import type { ArenaChanges, MarkArena, SlotRange } from '../model/MarkArena';
import type { KeyIndex } from '../model/KeyIndex';
import type { Layer } from '../spec/sonar-spec';
import type { Color, SonarTheme } from './Backend';
import { BoundsIndex } from './BoundsIndex';
import { channelReader, NULL_LONG } from './values';
import {
  colorStops,
  paletteIndex,
  rampColor,
  styleColor,
  styleNumber,
} from './StyleScales';

export const STYLE_NAMES = [
  'color',
  'size',
  'opacity',
  'symbol',
  'line_width',
  'line_dash',
] as const;
export type StyleName = (typeof STYLE_NAMES)[number];
export type StyleValue = string | number | undefined;

const GROUP_SEQUENCES: Partial<
  Record<StyleName, readonly (string | number)[]>
> = {
  symbol: ['circle', 'square', 'diamond', 'triangle', 'cross', 'x'],
  line_dash: ['solid', 'dash', 'dot', 'dashdot'],
  line_width: [1.5, 3, 4.5],
  size: [3, 5, 7, 9],
  opacity: [1, 0.75, 0.5],
};

/** Incremental per-layer style domains and lookups; no DOM or engine subscriptions. */
export class StyleEncoding {
  groupSlots?: ReadonlyMap<bigint, number>;

  readonly bounds = new Map<string, BoundsIndex>();

  readonly domains = new Map<string, readonly [number, number]>();

  private readonly readers = new Map<
    string,
    (slot: number) => number | bigint
  >();

  ranges: readonly SlotRange[] = [];

  revision = 0;

  textRevision = 0;

  private categoryRevision = -1;

  /** Skip all row-style GPU storage for group-only or literal styling. */
  get hasRows(): boolean {
    return ['color', 'size', 'opacity'].some(
      name => this.layer.channels[name] !== undefined
    );
  }

  /** Create only the explicitly requested numeric bounds and channel readers. */
  constructor(
    readonly layer: Layer,
    readonly arena: MarkArena,
    readonly keys: KeyIndex
  ) {
    const selected = layer.options.by_style;
    if (
      selected !== undefined &&
      (!Array.isArray(selected) ||
        selected.some(
          name => !STYLE_NAMES.some(candidate => candidate === name)
        ) ||
        new Set(selected).size !== selected.length)
    ) {
      throw new Error(
        'INVALID_STYLE: by_style requires unique registered channel names'
      );
    }
    for (const name of STYLE_NAMES) {
      const channel = layer.channels[name];
      if (channel === undefined) continue;
      this.readers.set(name, channelReader(arena, channel));
      if (
        channel.type !== 'cat' &&
        ['color', 'size', 'opacity'].includes(name)
      ) {
        this.bounds.set(name, new BoundsIndex(arena, layer.id, channel, false));
      }
    }
  }

  /** Select automatic group channels without changing trace identity or row storage. */
  automatic(name: StyleName): boolean {
    const selected = this.layer.options.by_style ?? ['color'];
    return Array.isArray(selected) && selected.includes(name);
  }

  /** Track dirty payloads independently of domain changes, which update uniforms only. */
  update(changes: ArenaChanges): void {
    for (const name of STYLE_NAMES) {
      const channel = this.layer.channels[name];
      if (channel !== undefined) {
        this.readers.set(name, channelReader(this.arena, channel));
      }
    }
    for (const [name, bounds] of this.bounds) {
      const extent = bounds.update(changes);
      const configured = this.layer.options[`${name}_domain`];
      if (configured !== undefined) {
        if (
          !Array.isArray(configured) ||
          configured.length !== 2 ||
          typeof configured[0] !== 'number' ||
          typeof configured[1] !== 'number' ||
          !Number.isFinite(configured[0]) ||
          !Number.isFinite(configured[1]) ||
          configured[0] >= configured[1]
        ) {
          throw new Error(`INVALID_STYLE: ${name}_domain`);
        }
        this.domains.set(name, [configured[0], configured[1]]);
      } else {
        this.domains.set(
          name,
          extent === undefined ? [0, 1] : [Number(extent[0]), Number(extent[1])]
        );
      }
    }
    const ranges: SlotRange[] = [...changes.active];
    const text =
      this.layer.mark === 'text' ? this.layer.channels.text : undefined;
    if (
      text !== undefined &&
      (changes.resized ||
        changes.active.length > 0 ||
        changes.columns.has(text.slot) ||
        this.categoryRevision !== this.keys.categoryRevision)
    ) {
      this.textRevision += 1;
    }
    for (const name of STYLE_NAMES) {
      const channel = this.layer.channels[name];
      if (channel === undefined) continue;
      const columns =
        channel.type === 'i64'
          ? [`${channel.slot}Hi`, `${channel.slot}Lo`]
          : [channel.slot];
      for (const column of columns) {
        ranges.push(...(changes.columns.get(column) ?? []));
      }
    }
    const categoriesChanged =
      this.categoryRevision !== this.keys.categoryRevision;
    const categorical = STYLE_NAMES.some(
      name => this.layer.channels[name]?.type === 'cat'
    );
    if (changes.resized || (categoriesChanged && categorical)) {
      ranges.push({ start: 0, end: this.arena.active.length });
    }
    this.categoryRevision = this.keys.categoryRevision;
    ranges.sort((a, b) => a.start - b.start);
    const joined: { start: number; end: number }[] = [];
    for (const range of ranges) {
      const last = joined[joined.length - 1];
      if (last !== undefined && last.end >= range.start) {
        last.end = Math.max(last.end, range.end);
      } else joined.push({ ...range });
    }
    this.ranges = joined;
    this.revision += 1;
  }

  /** Resolve category values through dictionary identities, never stringifying IDs. */
  private value(name: StyleName, slot: number): StyleValue {
    const channel = this.layer.channels[name];
    const read = this.readers.get(name);
    if (channel === undefined || read === undefined) return undefined;
    const value = read(slot);
    if (
      value === NULL_LONG ||
      (typeof value === 'number' && !Number.isFinite(value))
    ) {
      return undefined;
    }
    if (channel.type !== 'cat') return Number(value);
    const entry = this.keys.category(this.layer.id, `@${name}`, BigInt(value));
    if (entry === undefined || entry.key.endsWith(':N;')) return undefined;
    return entry.label;
  }

  /** Map one category or identity value, preserving explicit null fallthrough. */
  mapped(name: StyleName, slot: number): StyleValue {
    const value = this.value(name, slot);
    if (value === undefined) return undefined;
    const map = this.layer.options[`${name}_map`];
    if (map !== null && typeof map === 'object' && !Array.isArray(map)) {
      const mapped = Object.prototype.hasOwnProperty.call(map, String(value))
        ? map[String(value)]
        : undefined;
      if (mapped === null || mapped === undefined) return undefined;
      if (typeof mapped !== 'string' && typeof mapped !== 'number') {
        throw new Error(
          `INVALID_STYLE: ${name}_map contains a non-style value`
        );
      }
      return mapped;
    }
    return value;
  }

  /** Resolve group precedence once per draw without rebuilding row geometry. */
  group(name: StyleName, group: bigint, slot: number): StyleValue {
    const override = this.keys.group(this.layer.id, group)?.styles[name];
    if (override !== undefined) return override;
    const channel = this.layer.channels[name];
    const map = this.layer.options[`${name}_map`];
    if (
      channel === undefined &&
      map !== null &&
      typeof map === 'object' &&
      !Array.isArray(map)
    ) {
      const entry = this.keys.group(this.layer.id, group);
      const key =
        entry?.by.length === 1
          ? String(entry.by[0])
          : JSON.stringify(entry?.by ?? []);
      const mapped = map[key];
      if (typeof mapped === 'string' || typeof mapped === 'number') {
        return mapped;
      }
    }
    if (channel !== undefined && !['color', 'size', 'opacity'].includes(name)) {
      const mapped = this.mapped(name, slot);
      if (mapped !== undefined) return mapped;
    }
    const literal = this.layer.options[name];
    if (typeof literal === 'string' || typeof literal === 'number') {
      return literal;
    }
    const sequence = this.layer.options[`${name}_sequence`];
    if (Array.isArray(sequence) && sequence.length > 0) {
      const index =
        this.groupSlots?.get(group) ?? this.keys.paletteSlot(group) ?? 0;
      const value = sequence[index % sequence.length];
      if (typeof value === 'string' || typeof value === 'number') return value;
    }
    const fallback = this.layer.options[`${name}_default`];
    if (typeof fallback === 'string' || typeof fallback === 'number') {
      return fallback;
    }
    const defaults = GROUP_SEQUENCES[name];
    if (
      defaults !== undefined &&
      this.layer.by.length > 0 &&
      this.automatic(name)
    ) {
      const index =
        this.groupSlots?.get(group) ?? this.keys.paletteSlot(group) ?? 0;
      return defaults[index % defaults.length];
    }
    return undefined;
  }

  /** Whether a keys override must win over the per-row channel in the shader. */
  override(name: StyleName, group: bigint): boolean {
    return this.keys.group(this.layer.id, group)?.styles[name] !== undefined;
  }

  /** Return continuous domain/output parameters; missing raw values use group defaults. */
  numeric(name: 'size' | 'opacity'): readonly number[] {
    const channel = this.layer.channels[name];
    if (channel === undefined || channel.type === 'cat') return [0, 1, 0, -1];
    if (
      this.layer.options[`${name}_map`] === 'identity' ||
      typeof this.layer.options[`${name}_map`] === 'object'
    ) {
      return [0, 1, 0, -2];
    }
    const domain = this.domains.get(name) ?? [0, 1];
    const output =
      this.layer.options[`${name}_range`] ??
      (name === 'size' ? [2, 12] : [0.1, 1]);
    if (!Array.isArray(output) || output.length !== 2) {
      throw new Error(`INVALID_STYLE: ${name}_range`);
    }
    return [
      ...domain,
      styleNumber(output[0], name),
      styleNumber(output[1], name),
    ];
  }

  /** Encode raw numbers and categorical styles into one optional row-style buffer. */
  row(slot: number, theme: SonarTheme): readonly number[] {
    let color: readonly number[] = [0, 0, 0, -1];
    let raw = 0;
    const channel = this.layer.channels.color;
    const value = this.mapped('color', slot);
    if (value !== undefined) {
      if (typeof value === 'number' && channel?.type !== 'cat') {
        color = [0, 0, 0, -2];
        raw = value;
      } else if (typeof value === 'string') {
        const map = this.layer.options.color_map;
        if (map === 'identity' || (map !== null && typeof map === 'object')) {
          color = styleColor(value, theme);
        } else {
          const id = this.readers.get('color')?.(slot);
          color =
            theme.palette[paletteIndex(BigInt(id ?? 0), theme.palette.length)];
        }
      }
    }
    const numeric = (name: 'size' | 'opacity'): number => {
      const mapped = this.mapped(name, slot);
      if (mapped === undefined) return NaN;
      if (typeof mapped !== 'number' || !Number.isFinite(mapped)) {
        throw new Error(`INVALID_STYLE: numeric ${name} channel required`);
      }
      const map = this.layer.options[`${name}_map`];
      if (map === 'identity' || (map !== null && typeof map === 'object')) {
        return styleNumber(mapped, name);
      }
      return mapped;
    };
    const size = numeric('size');
    const opacity = numeric('opacity');
    return [
      ...color,
      raw,
      Number.isNaN(size) ? 0 : size,
      Number.isNaN(opacity) ? 0 : opacity,
      (Number.isNaN(size) ? 0 : 1) | (Number.isNaN(opacity) ? 0 : 2),
    ];
  }

  /** Share the exact renderer ramp with the DOM colorbar. */
  stops(): readonly string[] {
    return colorStops(
      this.layer.options.color_range ?? this.layer.options.color_scale
    );
  }

  /** Resolve one hovered row with the same group precedence and ramp as the shader. */
  color(slot: number, group: bigint, theme: SonarTheme): Color {
    const literal = this.group('color', group, slot);
    const index =
      this.groupSlots?.get(group) ?? this.keys.paletteSlot(group) ?? 0;
    const fallback =
      typeof literal === 'string'
        ? styleColor(literal, theme)
        : theme.palette[
            this.automatic('color') ? index % theme.palette.length : 0
          ];
    if (this.override('color', group)) return fallback;
    const row = this.row(slot, theme);
    if (row[3] >= 0) return [row[0], row[1], row[2], row[3]];
    if (row[3] !== -2) return fallback;
    const [low, high] = this.domains.get('color') ?? [0, 1];
    const fraction =
      high > low
        ? Math.max(
            0,
            Math.min(1, (row[4] - low) / Math.max(high - low, 0.000001))
          )
        : 0.5;
    return rampColor(this.stops(), fraction, theme);
  }
}
