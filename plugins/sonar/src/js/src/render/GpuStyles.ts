import type { DrawGroup, SonarTheme } from './Backend';
import type { StyleEncoding } from './StyleEncoding';
import { styleColor } from './StyleScales';
import { GpuText } from './GpuText';

/** Optional packed row styles and unlimited ramp stops share one storage binding. */
export class GpuStyles {
  private buffer?: GPUBuffer;

  private capacity = -1;

  private stops = '';

  private revision = -1;

  private theme = '';

  private resolveColor?: SonarTheme['resolveColor'];

  private size = 0;

  private selected?: ReadonlySet<number>;

  private readonly symbols = new Map<string, number>();

  private readonly text = new GpuText();

  textOffset = 0;

  gradientOffset = 0;

  /** Locate a cached SVG mask inside the shared packed storage buffer. */
  symbolOffset(path: string): number {
    const offset = this.symbols.get(path);
    if (offset === undefined) {
      throw new Error('SYMBOL_UNAVAILABLE: mask not uploaded');
    }
    return offset;
  }

  /** Locate the ramp after optional row storage, not after unneeded mark capacity. */
  get rampOffset(): number {
    return this.capacity;
  }

  /** Keep each buffer figure-owned and within the device's actual storage limits. */
  constructor(private readonly device: GPUDevice) {}

  /** Report owned storage for the existing benchmark counters. */
  get bytes(): number {
    return this.size;
  }

  /** Pack changed channel ranges only; domain/navigation changes do not rewrite rows. */
  sync(
    style: StyleEncoding,
    theme: SonarTheme,
    groups: readonly DrawGroup[],
    selected?: ReadonlySet<number>
  ): GPUBuffer {
    const capacity =
      style.hasRows || selected !== undefined ? style.arena.active.length : 0;
    const stops = style.stops();
    const gradient = style.layer.options.fill_gradient;
    const gradientStops =
      Array.isArray(gradient) &&
      gradient.every(stop => typeof stop === 'string')
        ? gradient
        : [];
    const paths = [
      ...new Set(
        groups
          .map(group =>
            style.group('symbol', group.group ?? BigInt(0), group.slots[0] ?? 0)
          )
          .filter(
            (value): value is string =>
              typeof value === 'string' && /^[Mm]/.test(value)
          )
      ),
    ];
    this.text.sync(
      style,
      theme,
      groups,
      Math.min(
        this.device.limits.maxStorageBufferBindingSize,
        this.device.limits.maxBufferSize
      )
    );
    const signature = JSON.stringify([
      stops,
      gradientStops,
      paths,
      this.text.revision,
    ]);
    let fresh = false;
    if (
      this.buffer === undefined ||
      this.capacity !== capacity ||
      this.stops !== signature
    ) {
      this.dispose();
      this.capacity = capacity;
      this.stops = signature;
      this.gradientOffset = capacity + stops.length + paths.length * 512;
      this.textOffset = this.gradientOffset + gradientStops.length;
      this.size = Math.max(
        32,
        this.textOffset * 32 + this.text.data.byteLength
      );
      if (
        this.size > this.device.limits.maxStorageBufferBindingSize ||
        this.size > this.device.limits.maxBufferSize
      ) {
        throw new Error(`VRAM_BUDGET: row styles need ${this.size} bytes`);
      }
      this.buffer = this.device.createBuffer({
        label: 'Sonar optional row styles',
        size: this.size,
        usage: GPUBufferUsage.STORAGE | GPUBufferUsage.COPY_DST,
      });
      fresh = true;
      this.symbols.clear();
      paths.forEach((path, i) =>
        this.symbols.set(path, capacity + stops.length + i * 512)
      );
      if (this.text.data.length > 0) {
        this.device.queue.writeBuffer(
          this.buffer,
          this.textOffset * 32,
          this.text.data
        );
      }
    }
    const themeSignature = JSON.stringify(theme);
    const themeChanged =
      this.theme !== themeSignature || this.resolveColor !== theme.resolveColor;
    const selectionChanged = this.selected !== selected;
    if (
      capacity > 0 &&
      (fresh ||
        themeChanged ||
        selectionChanged ||
        this.revision !== style.revision)
    ) {
      const ranges =
        fresh || themeChanged || selectionChanged
          ? [{ start: 0, end: capacity }]
          : style.ranges;
      const layers = style.arena.columns.get('Layer');
      for (const range of ranges) {
        const values = new Float32Array((range.end - range.start) * 8);
        for (let slot = range.start; slot < range.end; slot += 1) {
          if (
            style.arena.active[slot] === 0 ||
            layers?.[slot] !== style.layer.id
          ) {
            continue;
          }
          values.set(style.row(slot, theme), (slot - range.start) * 8);
          if (selected !== undefined && !selected.has(slot)) {
            values[(slot - range.start) * 8 + 7] |= 4;
          }
        }
        this.device.queue.writeBuffer(this.buffer, range.start * 32, values);
      }
    }
    if (fresh || themeChanged) {
      const values = new Float32Array(stops.length * 8);
      stops.forEach((value, i) => values.set(styleColor(value, theme), i * 8));
      this.device.queue.writeBuffer(this.buffer, capacity * 32, values);
      if (gradientStops.length > 0) {
        const colors = new Float32Array(gradientStops.length * 8);
        gradientStops.forEach((value, i) =>
          colors.set(styleColor(value, theme), i * 8)
        );
        this.device.queue.writeBuffer(
          this.buffer,
          this.gradientOffset * 32,
          colors
        );
      }
      for (const [path, offset] of this.symbols) {
        if (theme.resolveSymbol === undefined) {
          throw new Error('SYMBOL_UNAVAILABLE: SVG resolver required');
        }
        const mask = theme.resolveSymbol(path);
        if (mask.length !== 4096) {
          throw new Error('INVALID_STYLE: expected 64x64 symbol mask');
        }
        this.device.queue.writeBuffer(
          this.buffer,
          offset * 32,
          new Float32Array(mask)
        );
      }
    }
    this.theme = themeSignature;
    this.resolveColor = theme.resolveColor;
    this.revision = style.revision;
    this.selected = selected;
    return this.buffer;
  }

  /** Release optional GPU storage on chart close or arena growth. */
  dispose(): void {
    this.buffer?.destroy();
    this.buffer = undefined;
    this.size = 0;
  }
}
