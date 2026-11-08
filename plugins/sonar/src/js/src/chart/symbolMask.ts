/** Rasterize an arbitrary SVG path into a normalized optional 64-pixel symbol mask. */
export function symbolMask(path: string): Float32Array {
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  const shape = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  shape.setAttribute('d', path);
  svg.append(shape);
  svg.style.cssText = 'position:fixed;visibility:hidden;width:0;height:0';
  document.body.append(svg);
  try {
    const bounds = shape.getBBox();
    if (bounds.width <= 0 || bounds.height <= 0) {
      throw new Error('INVALID_STYLE: SVG symbol path has no area');
    }
    const canvas = document.createElement('canvas');
    canvas.width = 64;
    canvas.height = 64;
    const context = canvas.getContext('2d');
    if (context === null) {
      throw new Error('SYMBOL_UNAVAILABLE: Canvas2D required');
    }
    const scale = 62 / Math.max(bounds.width, bounds.height);
    context.translate(32, 32);
    context.scale(scale, scale);
    context.translate(
      -bounds.x - bounds.width / 2,
      -bounds.y - bounds.height / 2
    );
    context.fill(new Path2D(path));
    const { data } = context.getImageData(0, 0, 64, 64);
    return Float32Array.from(
      { length: 4096 },
      (_, index) => data[index * 4 + 3] / 255
    );
  } finally {
    svg.remove();
  }
}
