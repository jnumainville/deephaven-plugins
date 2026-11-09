import type { Color, SonarTheme } from '../render/Backend';
import { symbolMask } from './symbolMask';
import { textMask } from './textMask';

const DEFAULT_PALETTE = [
  '#636efa',
  '#ef553b',
  '#00cc96',
  '#ab63fa',
  '#ffa15a',
  '#19d3f3',
  '#ff6692',
  '#b6e880',
  '#ff97ff',
  '#fecb52',
];

/** Split the host colorway without splitting spaces/commas inside CSS color functions. */
function colorwayColors(value: string): string[] {
  const colors: string[] = [];
  let depth = 0;
  let start = 0;
  for (let i = 0; i < value.length; i += 1) {
    if (value[i] === '(') depth += 1;
    else if (value[i] === ')') depth -= 1;
    else if (depth === 0 && /[\s,]/.test(value[i])) {
      if (i > start) colors.push(value.slice(start, i));
      start = i + 1;
    }
  }
  if (start < value.length) colors.push(value.slice(start));
  return colors;
}

/** Resolve CSS colors through the browser, including variables and modern color syntax. */
export function resolveTheme(element: HTMLElement): SonarTheme {
  const styles = getComputedStyle(element);
  const hostPalette = colorwayColors(
    styles.getPropertyValue('--dh-color-chart-colorway').trim()
  );
  const palette = hostPalette.length > 0 ? hostPalette : DEFAULT_PALETTE;
  const canvas = document.createElement('canvas');
  canvas.width = 1;
  canvas.height = 1;
  const context = canvas.getContext('2d', { willReadFrequently: true });
  if (context === null) {
    throw new Error('THEME_UNAVAILABLE: color resolution requires Canvas2D');
  }
  /** Read an inherited Sonar override, then the host theme, then an explicit default. */
  const property = (name: string, host: string, fallback: string): string =>
    styles.getPropertyValue(name).trim() ||
    styles.getPropertyValue(host).trim() ||
    fallback;
  /** Decode into normalized sRGB components suitable for a GPU clear/uniform. */
  const color = (value: string): Color => {
    if (!CSS.supports('color', value)) {
      throw new Error(`INVALID_THEME: invalid color ${value}`);
    }
    let resolved = value;
    if (/var\(|currentcolor/i.test(value)) {
      const probe = document.createElement('span');
      probe.style.color = value;
      element.append(probe);
      try {
        resolved = getComputedStyle(probe).color;
      } finally {
        probe.remove();
      }
    }
    context.clearRect(0, 0, 1, 1);
    context.fillStyle = resolved;
    context.fillRect(0, 0, 1, 1);
    const { data } = context.getImageData(0, 0, 1, 1);
    return [data[0] / 255, data[1] / 255, data[2] / 255, data[3] / 255];
  };
  /** Reject invalid dimensions instead of quietly reverting a CSS customization. */
  const positive = (name: string, fallback: number): number => {
    const raw = styles.getPropertyValue(name).trim();
    const value = raw === '' ? fallback : Number(raw.replace(/px$/, ''));
    if (!Number.isFinite(value) || value <= 0) {
      throw new Error(`INVALID_THEME: ${name} must be positive`);
    }
    return value;
  };
  return {
    resolveColor: color,
    resolveSymbol: symbolMask,
    resolveText: textMask,
    background: color(
      property('--sn-background', '--dh-color-chart-plot-bg', '#ffffff')
    ),
    foreground: property(
      '--sn-foreground',
      '--dh-color-chart-title',
      '#20242b'
    ),
    grid: property('--sn-grid-color', '--dh-color-chart-grid', '#dce1e8'),
    palette: palette.map((fallback, i) =>
      color(styles.getPropertyValue(`--sn-color-${i}`).trim() || fallback)
    ),
    lineWidth: positive('--sn-line-width', 1.5),
    pointRadius: positive('--sn-point-radius', 3),
    positive: color(
      property('--sn-positive-color', '--dh-color-positive', '#007a4d')
    ),
    negative: color(
      property('--sn-negative-color', '--dh-color-negative', '#b81f24')
    ),
    font:
      styles.getPropertyValue('--sn-font').trim() ||
      `12px ${
        styles.getPropertyValue('--font-family-sans-serif').trim() ||
        'sans-serif'
      }`,
  };
}

/** Watch ancestor overrides and stylesheets, never chart-generated DOM mutations. */
export function observeTheme(
  element: HTMLElement,
  changed: () => void
): () => void {
  const observer = new MutationObserver(changed);
  let ancestor: HTMLElement | null = element;
  while (ancestor !== null) {
    observer.observe(ancestor, {
      attributes: true,
      attributeFilter: ['class', 'style'],
    });
    ancestor = ancestor.parentElement;
  }
  observer.observe(document.head, {
    childList: true,
    subtree: true,
    characterData: true,
    attributes: true,
    attributeFilter: ['href', 'media', 'disabled'],
  });
  const media = matchMedia('(prefers-color-scheme: dark)');
  media.addEventListener('change', changed);
  return () => {
    observer.disconnect();
    media.removeEventListener('change', changed);
  };
}
