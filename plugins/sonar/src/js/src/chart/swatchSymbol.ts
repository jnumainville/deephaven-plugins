const paths: Readonly<Record<string, string>> = {
  circle: 'M1 0A1 1 0 1 0 -1 0A1 1 0 1 0 1 0',
  square: 'M-1 -1H1V1H-1Z',
  diamond: 'M0 -1L1 0L0 1L-1 0Z',
  triangle: 'M0 -1L0.866025 0.5H-0.866025Z',
  cross: 'M-0.3 -1H0.3V-0.3H1V0.3H0.3V1H-0.3V0.3H-1V-0.3H-0.3Z',
  x: 'M-0.7 -1L0 -0.3L0.7 -1L1 -0.7L0.3 0L1 0.7L0.7 1L0 0.3L-0.7 1L-1 0.7L-0.3 0L-1 -0.7Z',
};

interface SwatchSymbol {
  path: string;
  bounds: { x: number; y: number; width: number; height: number };
  mask: string;
}

const cache = new Map<string, SwatchSymbol>();

/** Share normalized symbol outlines between masked DOM swatches and PNG painting. */
export function swatchSymbol(symbol: string): SwatchSymbol {
  const cached = cache.get(symbol);
  if (cached !== undefined) return cached;
  const path = paths[symbol] ?? symbol;
  let bounds = { x: -1, y: -1, width: 2, height: 2 };
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  const shape = document.createElementNS('http://www.w3.org/2000/svg', 'path');
  shape.setAttribute('d', path);
  svg.append(shape);
  if (paths[symbol] === undefined) {
    svg.style.cssText = 'position:fixed;visibility:hidden;width:0;height:0';
    document.body.append(svg);
    try {
      bounds = shape.getBBox();
      if (bounds.width <= 0 || bounds.height <= 0) {
        throw new Error('INVALID_STYLE: SVG symbol path has no area');
      }
    } finally {
      svg.remove();
    }
  }
  const size = Math.max(bounds.width, bounds.height);
  const x = bounds.x + (bounds.width - size) / 2;
  const y = bounds.y + (bounds.height - size) / 2;
  svg.removeAttribute('style');
  svg.setAttribute('viewBox', `${x} ${y} ${size} ${size}`);
  const result = {
    path,
    bounds: { x, y, width: size, height: size },
    mask: `url("data:image/svg+xml,${encodeURIComponent(
      new XMLSerializer().serializeToString(svg)
    )}")`,
  };
  if (cache.size >= 128) cache.clear();
  cache.set(symbol, result);
  return result;
}
