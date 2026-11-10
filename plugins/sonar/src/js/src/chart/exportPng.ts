/* eslint-disable no-continue -- Skip invisible chrome and parent elements while painting export text. */
import { swatchSymbol } from './swatchSymbol';
/** Decode a local snapshot with explicit failures rather than downloading a blank image. */
async function image(source: string): Promise<HTMLImageElement> {
  const result = new Image();
  result.src = source;
  await result.decode();
  return result;
}

/** Wrap complete legend names at word boundaries without clipping long words. */
function wrapText(
  context: CanvasRenderingContext2D,
  text: string,
  width: number
): string[] {
  const lines: string[] = [];
  let line = '';
  for (const word of text.split(/\s+/).filter(Boolean)) {
    const candidate = line === '' ? word : `${line} ${word}`;
    if (context.measureText(candidate).width <= width) {
      line = candidate;
      continue;
    }
    if (line !== '') lines.push(line);
    line = '';
    for (const character of word) {
      const part = line + character;
      if (line !== '' && context.measureText(part).width > width) {
        lines.push(line);
        line = character;
      } else {
        line = part;
      }
    }
  }
  if (line !== '' || lines.length === 0) lines.push(line);
  return lines;
}

/** Match CSS ellipsis for chrome labels that are not trace names. */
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

interface ExportLegendRow {
  legend: HTMLElement;
  buttonTop: number;
  buttonHeight: number;
  height: number;
  offset: number;
  label: HTMLElement;
  firstLine: HTMLElement | null;
  text: string;
  lines: string[];
  lineHeight: number;
}

interface ExportLegendLayout {
  rows: Map<HTMLButtonElement, ExportLegendRow>;
  expandedHeights: Map<HTMLElement, number>;
  extraHeight: number;
}

/** Paint a legend swatch with its CSS mark shape and continuous color ramp. */
function paintSwatch(
  context: CanvasRenderingContext2D,
  node: HTMLElement,
  style: CSSStyleDeclaration,
  x: number,
  y: number,
  width: number,
  height: number
): void {
  context.save();
  context.beginPath();
  if (node.dataset.symbol !== undefined) {
    const symbol = swatchSymbol(node.dataset.symbol);
    const transform = context.getTransform();
    context.translate(x, y);
    context.scale(width / symbol.bounds.width, height / symbol.bounds.height);
    context.translate(-symbol.bounds.x, -symbol.bounds.y);
    context.clip(new Path2D(symbol.path));
    context.setTransform(transform);
  } else {
    const radius = Math.min(
      parseFloat(style.borderRadius) || 0,
      width / 2,
      height / 2
    );
    context.roundRect(x, y, width, height, radius);
  }
  if (node.dataset.symbol === undefined) context.clip();
  context.fillStyle = style.backgroundColor;
  context.fillRect(x, y, width, height);
  if (style.backgroundImage.startsWith('linear-gradient(')) {
    const colors = style.backgroundImage.match(/rgba?\([^)]*\)/g);
    if (colors !== null && colors.length > 1) {
      const horizontal = /\bto\s+(left|right)\b/.test(style.backgroundImage);
      const reverse = /\bto\s+(left|bottom)\b/.test(style.backgroundImage);
      const ramp = horizontal
        ? context.createLinearGradient(
            reverse ? x + width : x,
            y,
            reverse ? x : x + width,
            y
          )
        : context.createLinearGradient(
            x,
            reverse ? y : y + height,
            x,
            reverse ? y + height : y
          );
      colors.forEach((color, i) =>
        ramp.addColorStop(i / (colors.length - 1), color)
      );
      context.fillStyle = ramp;
      context.fillRect(x, y, width, height);
    }
  }
  context.restore();
}

/** Measure complete visible legend names and reserve non-overlapping export rows. */
function measureLegendLayout(
  element: HTMLDivElement,
  context: CanvasRenderingContext2D
): ExportLegendLayout {
  const rows = new Map<HTMLButtonElement, ExportLegendRow>();
  const expandedHeights = new Map<HTMLElement, number>();
  for (const button of element.querySelectorAll<HTMLButtonElement>(
    '.sonar-legend-items > button'
  )) {
    const legend = button.closest<HTMLElement>('.sonar-legend');
    const list = button.closest<HTMLElement>('.sonar-legend-list');
    const label = button.querySelector<HTMLElement>('.sonar-legend-label');
    if (legend === null || label === null) continue;
    const labelBounds = label.getBoundingClientRect();
    const buttonBounds = button.getBoundingClientRect();
    if (labelBounds.width === 0 || buttonBounds.height === 0) continue;
    const horizontal =
      legend.classList.contains('sonar-legend-top') ||
      legend.classList.contains('sonar-legend-bottom');
    const listBounds = list?.getBoundingClientRect();
    if (
      listBounds !== undefined &&
      (buttonBounds.bottom <= listBounds.top ||
        buttonBounds.top >= listBounds.bottom ||
        buttonBounds.right <= listBounds.left ||
        buttonBounds.left >= listBounds.right)
    ) {
      continue;
    }
    const lineElement = label.querySelector<HTMLElement>(
      '.sonar-legend-label-line'
    );
    const lineStyle =
      lineElement === null
        ? getComputedStyle(label)
        : getComputedStyle(lineElement);
    const font =
      lineStyle.font || getComputedStyle(label).font || '12px sans-serif';
    context.font = font;
    const text = button.title || label.innerText || label.textContent || '';
    const lines = wrapText(context, text, labelBounds.width);
    const parsedLineHeight = parseFloat(lineStyle.lineHeight);
    const fontSize = parseFloat(lineStyle.fontSize) || 12;
    const lineHeight =
      Number.isFinite(parsedLineHeight) && parsedLineHeight > 0
        ? parsedLineHeight
        : fontSize * 1.25;
    const rowHeight = Math.max(
      buttonBounds.height,
      lines.length * lineHeight + 8
    );
    const extraHeight = rowHeight - buttonBounds.height;
    const priorExpansion = expandedHeights.get(legend) ?? 0;
    const topShift =
      !horizontal && priorExpansion === 0 && listBounds !== undefined
        ? Math.max(0, listBounds.top - buttonBounds.top)
        : 0;
    const offset = horizontal ? 0 : priorExpansion + topShift;
    rows.set(button, {
      legend,
      buttonTop: buttonBounds.top,
      buttonHeight: buttonBounds.height,
      height: rowHeight,
      offset,
      label,
      firstLine: lineElement,
      text,
      lines,
      lineHeight,
    });
    expandedHeights.set(
      legend,
      horizontal
        ? Math.max(priorExpansion, extraHeight)
        : priorExpansion + topShift + extraHeight
    );
  }
  return {
    rows,
    expandedHeights,
    extraHeight: Math.max(0, ...expandedHeights.values()),
  };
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
  let context = output.getContext('2d');
  if (context === null) {
    throw new Error('PNG_EXPORT_FAILED: 2D context unavailable');
  }
  const legendLayout = measureLegendLayout(element, context);
  const exportHeight = height + legendLayout.extraHeight;
  output.height = Math.round(exportHeight * ratio);
  context = output.getContext('2d');
  if (context === null) {
    throw new Error('PNG_EXPORT_FAILED: 2D context unavailable');
  }
  const imageWidth = output.width;
  const imageHeight = Math.round(height * ratio);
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
      context.drawImage(decoded[i], 0, 0, imageWidth, imageHeight);
    }
  });
  context.drawImage(await image(marks), 0, 0, imageWidth, imageHeight);
  overlays.forEach((svg, i) => {
    if (svg.classList.contains('sonar-axes')) {
      context.drawImage(decoded[i], 0, 0, imageWidth, imageHeight);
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
    const rowButton = node.closest<HTMLButtonElement>(
      '.sonar-legend-items > button'
    );
    const legendRow =
      rowButton === null ? undefined : legendLayout.rows.get(rowButton);
    const isButton = node === rowButton;
    const rowOffset = legendRow?.offset ?? 0;
    const rowHeight = legendRow?.height ?? rect.height;
    const verticalCenter =
      legendRow === undefined || isButton
        ? 0
        : (legendRow.height - legendRow.buttonHeight) / 2;
    context.save();
    context.beginPath();
    context.rect(0, 0, width, exportHeight);
    context.clip();
    let opacity = 1;
    for (
      let ancestor: HTMLElement | null = node;
      ancestor !== null && ancestor !== element;
      ancestor = ancestor.parentElement
    ) {
      const presentation = getComputedStyle(ancestor);
      opacity *= Number(presentation.opacity);
      const expandedLegend =
        legendRow !== undefined &&
        legendRow.height > legendRow.buttonHeight &&
        (ancestor === legendRow.legend ||
          ancestor.classList.contains('sonar-legend-list') ||
          ancestor.classList.contains('sonar-legend-label') ||
          ancestor.classList.contains('sonar-legend-label-line') ||
          ancestor === rowButton);
      const clipX = presentation.overflowX !== 'visible';
      const exportLabel =
        legendRow !== undefined &&
        (ancestor === legendRow.label ||
          ancestor.classList.contains('sonar-legend-label-line'));
      const clipY =
        presentation.overflowY !== 'visible' && !expandedLegend && !exportLabel;
      if (clipX || clipY) {
        const clip = ancestor.getBoundingClientRect();
        const clipYPosition = clip.top - bounds.top;
        context.beginPath();
        context.rect(
          clipX ? clip.left - bounds.left + ancestor.clientLeft : 0,
          clipY ? clipYPosition + ancestor.clientTop : 0,
          clipX ? ancestor.clientWidth : width,
          clipY ? ancestor.clientHeight : exportHeight
        );
        context.clip();
      }
    }
    const x = rect.left - bounds.left;
    const y = rect.top - bounds.top + rowOffset + verticalCenter;
    const panelExpansion = legendLayout.expandedHeights.get(node) ?? 0;
    const paintHeight = isButton ? rowHeight : rect.height + panelExpansion;
    context.globalAlpha = opacity;
    context.fillStyle = style.backgroundColor;
    if (node.classList.contains('sonar-legend-swatch')) {
      paintSwatch(context, node, style, x, y, rect.width, rect.height);
    } else {
      context.fillRect(x, y, rect.width, paintHeight);
    }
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
    if (
      legendRow !== undefined &&
      node.classList.contains('sonar-legend-label-line')
    ) {
      if (node !== legendRow.firstLine) {
        context.restore();
        continue;
      }
      const labelStyle = getComputedStyle(legendRow.label);
      const lineStyle = getComputedStyle(node);
      const labelBounds = legendRow.label.getBoundingClientRect();
      const textHeight = legendRow.lines.length * legendRow.lineHeight;
      const textTop =
        legendRow.buttonTop -
        bounds.top +
        rowOffset +
        (legendRow.height - textHeight) / 2;
      context.font = lineStyle.font || labelStyle.font || '12px sans-serif';
      context.fillStyle = labelStyle.color;
      context.textBaseline = 'top';
      context.textAlign = 'left';
      const text =
        labelStyle.textTransform === 'capitalize'
          ? legendRow.text.replace(/\b\w/g, letter => letter.toUpperCase())
          : legendRow.text;
      const lines = wrapText(context, text, labelBounds.width);
      lines.forEach((line, index) => {
        context.fillText(
          line,
          labelBounds.left - bounds.left,
          textTop + index * legendRow.lineHeight
        );
      });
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
