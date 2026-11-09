/* eslint-disable no-continue -- Skip invisible chrome and parent elements while painting export text. */
/** Decode a local snapshot with explicit failures rather than downloading a blank image. */
async function image(source: string): Promise<HTMLImageElement> {
  const result = new Image();
  result.src = source;
  await result.decode();
  return result;
}

/** Match CSS single-line ellipsis without squeezing the exported font. */
function ellipsize(
  context: CanvasRenderingContext2D,
  text: string,
  width: number
): string {
  if (context.measureText(text).width <= width) return text;
  const suffix = '\u2026';
  if (context.measureText(suffix).width > width) return '';
  let low = 0;
  let high = text.length;
  while (low < high) {
    const middle = Math.ceil((low + high) / 2);
    if (context.measureText(text.slice(0, middle) + suffix).width <= width) {
      low = middle;
    } else high = middle - 1;
  }
  return text.slice(0, low) + suffix;
}

/** Composite captured GPU marks with styled DOM chrome into a standalone PNG. */
export async function exportPng(
  element: HTMLDivElement,
  marks: string
): Promise<Blob> {
  const ratio = window.devicePixelRatio || 1;
  const width = element.clientWidth;
  const height = element.clientHeight;
  const output = document.createElement('canvas');
  output.width = Math.round(width * ratio);
  output.height = Math.round(height * ratio);
  const context = output.getContext('2d');
  if (context === null) {
    throw new Error('PNG_EXPORT_FAILED: 2D context unavailable');
  }
  context.fillStyle = getComputedStyle(element).backgroundColor;
  context.fillRect(0, 0, output.width, output.height);
  const overlays = [
    ...element.querySelectorAll<SVGSVGElement>('.sonar-grid, .sonar-axes'),
  ];
  /** Inline computed presentation so downloaded axes do not depend on host stylesheets. */
  const svgImage = async (svg: SVGSVGElement): Promise<HTMLImageElement> => {
    const copy = svg.cloneNode(true);
    if (!(copy instanceof SVGSVGElement)) {
      throw new Error('PNG_EXPORT_FAILED: invalid axes');
    }
    const originals = [svg, ...svg.querySelectorAll('*')];
    const copies = [copy, ...copy.querySelectorAll('*')];
    originals.forEach((node, i) => {
      const style = getComputedStyle(node);
      copies[i].setAttribute(
        'style',
        [
          'color',
          'fill',
          'stroke',
          'stroke-width',
          'stroke-dasharray',
          'font',
          'opacity',
        ]
          .map(name => `${name}:${style.getPropertyValue(name)}`)
          .join(';')
      );
    });
    const source = `data:image/svg+xml;charset=utf-8,${encodeURIComponent(
      new XMLSerializer().serializeToString(copy)
    )}`;
    return image(source);
  };
  const decoded = await Promise.all(overlays.map(svgImage));
  overlays.forEach((svg, i) => {
    if (svg.classList.contains('sonar-grid')) {
      context.drawImage(decoded[i], 0, 0, output.width, output.height);
    }
  });
  context.drawImage(await image(marks), 0, 0, output.width, output.height);
  overlays.forEach((svg, i) => {
    if (svg.classList.contains('sonar-axes')) {
      context.drawImage(decoded[i], 0, 0, output.width, output.height);
    }
  });
  // Paint visible DOM chrome directly: foreignObject can taint downloaded canvases.
  const bounds = element.getBoundingClientRect();
  context.scale(ratio, ratio);
  for (const node of element.querySelectorAll<HTMLElement>(
    '.sonar-legend, .sonar-legend-header, .sonar-legend-items > button, .sonar-legend-swatch, .sonar-legend-label, .sonar-legend-label-line, .sonar-legend-stat-name, .sonar-legend-stat-value, .sonar-colorbar > span, .sonar-colorbar-ramp'
  )) {
    const rect = node.getBoundingClientRect();
    const style = getComputedStyle(node);
    if (rect.width === 0 || rect.height === 0) continue;
    context.save();
    context.beginPath();
    context.rect(0, 0, width, height);
    context.clip();
    let opacity = 1;
    for (
      let ancestor: HTMLElement | null = node;
      ancestor !== null && ancestor !== element;
      ancestor = ancestor.parentElement
    ) {
      const presentation = getComputedStyle(ancestor);
      opacity *= Number(presentation.opacity);
      const clipX = presentation.overflowX !== 'visible';
      const clipY = presentation.overflowY !== 'visible';
      if (clipX || clipY) {
        const clip = ancestor.getBoundingClientRect();
        context.beginPath();
        context.rect(
          clipX ? clip.left - bounds.left + ancestor.clientLeft : 0,
          clipY ? clip.top - bounds.top + ancestor.clientTop : 0,
          clipX ? ancestor.clientWidth : width,
          clipY ? ancestor.clientHeight : height
        );
        context.clip();
      }
    }
    const x = rect.left - bounds.left;
    const y = rect.top - bounds.top;
    context.globalAlpha = opacity;
    context.fillStyle = style.backgroundColor;
    context.fillRect(x, y, rect.width, rect.height);
    if (node.classList.contains('sonar-colorbar-ramp')) {
      const colors = style.backgroundImage.match(/rgba?\([^)]*\)/g);
      if (colors !== null && colors.length > 1) {
        const ramp = context.createLinearGradient(x, y + rect.height, x, y);
        colors.forEach((color, i) =>
          ramp.addColorStop(i / (colors.length - 1), color)
        );
        context.fillStyle = ramp;
        context.fillRect(x, y, rect.width, rect.height);
      }
    }
    if (node.children.length > 0) {
      context.restore();
      continue;
    }
    context.font = style.font || '12px sans-serif';
    context.fillStyle = style.color;
    context.textBaseline = 'middle';
    const align = style.textAlign;
    context.textAlign = align === 'right' || align === 'end' ? 'right' : 'left';
    const text =
      style.textTransform === 'capitalize'
        ? node.innerText.replace(/\b\w/g, letter => letter.toUpperCase())
        : node.innerText;
    context.fillText(
      style.textOverflow === 'ellipsis'
        ? ellipsize(context, text, node.clientWidth)
        : text,
      x + (context.textAlign === 'right' ? rect.width : 0),
      y + rect.height / 2
    );
    context.restore();
  }
  return new Promise((resolve, reject) => {
    output.toBlob(blob => {
      if (blob === null) {
        reject(new Error('PNG_EXPORT_FAILED: encoding failed'));
      } else resolve(blob);
    }, 'image/png');
  });
}
