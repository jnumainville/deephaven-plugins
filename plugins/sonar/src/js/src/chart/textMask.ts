import type { TextMask } from '../render/Backend';

/** Shape complete strings with the browser's fonts; no DOM label or HTML injection. */
export function textMask(text: string, font: string): TextMask {
  const scale = 2;
  const canvas = document.createElement('canvas');
  const context = canvas.getContext('2d', { willReadFrequently: true });
  if (context === null) {
    throw new Error('TEXT_UNAVAILABLE: label rasterization requires Canvas2D');
  }
  context.font = font;
  const lines = text.split('\n');
  const metrics = lines.map(line => context.measureText(line));
  const left = Math.max(0, ...metrics.map(m => m.actualBoundingBoxLeft));
  const right = Math.max(
    0,
    ...metrics.map(m => Math.max(m.width, m.actualBoundingBoxRight))
  );
  const sample = context.measureText('Mg');
  const ascent = sample.fontBoundingBoxAscent ?? sample.actualBoundingBoxAscent;
  const descent =
    sample.fontBoundingBoxDescent ?? sample.actualBoundingBoxDescent;
  const lineHeight = Math.max(1, Math.ceil((ascent + descent) * 1.25));
  const width = Math.max(1, Math.ceil((left + right + 2) * scale));
  const height = Math.max(
    1,
    Math.ceil((lines.length * lineHeight + 2) * scale)
  );
  canvas.width = width;
  canvas.height = height;
  context.scale(scale, scale);
  context.font = font;
  context.textBaseline = 'alphabetic';
  context.fillStyle = '#fff';
  lines.forEach((line, i) =>
    context.fillText(line, left + 1, i * lineHeight + ascent + 1)
  );
  const image = context.getImageData(0, 0, width, height).data;
  const pixels = new Uint8Array(width * height);
  for (let i = 0; i < pixels.length; i += 1) pixels[i] = image[i * 4 + 3];
  return { width, height, scale, pixels };
}
