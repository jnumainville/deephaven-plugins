import type { DrawGroup, SonarTheme, TextMask } from './Backend';
import type { StyleEncoding } from './StyleEncoding';
import { channelReader, NULL_LONG } from './values';

/** Pack optional string masks after row styles, sharing the existing storage binding. */
export class GpuText {
  data = new Float32Array(0);

  revision = 0;

  private signature = '';

  private masks = new Map<string, TextMask>();

  private font = '';

  /** Reuse rasterized strings; coordinate/navigation ticks never rebuild label coverage. */
  sync(
    style: StyleEncoding,
    theme: SonarTheme,
    groups: readonly DrawGroup[],
    maxBytes: number
  ): void {
    if (style.layer.mark !== 'text') return;
    const font =
      style.layer.options.font_size === undefined
        ? theme.font
        : theme.font.replace(
            /\d+(?:\.\d+)?px/,
            `${style.layer.options.font_size ?? 12}px`
          );
    const signature = JSON.stringify([
      style.textRevision,
      style.arena.active.length,
      font,
      groups.map(group => group.id),
    ]);
    if (signature === this.signature) return;
    if (theme.resolveText === undefined) {
      throw new Error('TEXT_UNAVAILABLE: text resolver required');
    }
    const channel = style.layer.channels.text;
    const read = channelReader(style.arena, channel);
    const slots = new Map<number, string>();
    const masks = new Map<string, TextMask>();
    const sameFont = this.font === font;
    let bytes = style.arena.active.length * 32;
    if (bytes > maxBytes) {
      throw new Error(`VRAM_BUDGET: annotation rows need ${bytes} bytes`);
    }
    for (const group of groups) {
      for (const slot of group.slots) {
        const id = BigInt(read(slot));
        if (id === NULL_LONG) continue;
        const label = style.keys.category(style.layer.id, '@text', id)?.label;
        if (label === undefined || label === '') continue;
        slots.set(slot, label);
        if (!masks.has(label)) {
          const cached = sameFont ? this.masks.get(label) : undefined;
          const mask = cached ?? theme.resolveText(label, font);
          if (
            mask.pixels.length !== mask.width * mask.height ||
            mask.scale <= 0
          ) {
            throw new Error('INVALID_ANNOTATION: malformed text coverage');
          }
          masks.set(label, mask);
          bytes += Math.ceil(mask.pixels.length / 24) * 32;
          if (bytes > maxBytes) {
            throw new Error(
              `VRAM_BUDGET: annotation labels need ${bytes} bytes`
            );
          }
        }
      }
    }
    const data = new Float32Array(bytes / 4);
    const offsets = new Map<string, number>();
    let offset = style.arena.active.length * 32;
    for (const [label, mask] of masks) {
      offsets.set(label, offset / 32);
      // Three coverage bytes fit exactly in a float; raw NaN bit patterns do not.
      for (let i = 0; i < mask.pixels.length; i += 3) {
        data[offset / 4 + i / 3] =
          mask.pixels[i] +
          (mask.pixels[i + 1] ?? 0) * 256 +
          (mask.pixels[i + 2] ?? 0) * 65536;
      }
      offset += Math.ceil(mask.pixels.length / 24) * 32;
    }
    for (const [slot, label] of slots) {
      const mask = masks.get(label);
      const start = offsets.get(label);
      if (mask === undefined || start === undefined) {
        throw new Error('TEXT_UNAVAILABLE: missing mask');
      }
      data.set(
        [
          mask.width / mask.scale,
          mask.height / mask.scale,
          start % 65536,
          Math.floor(start / 65536),
          mask.width,
          mask.height,
        ],
        slot * 8
      );
    }
    this.data = data;
    this.masks = masks;
    this.signature = signature;
    this.font = font;
    this.revision += 1;
  }
}
