import { useLayoutEffect, useRef, useState, type RefObject } from 'react';
import type { LegendItem } from './ChartInteractions';

/** Prefer word boundaries, then truncate only content exceeding a second measured line. */
export function legendLines(
  text: string,
  limit: number,
  measure: (text: string) => number
): string[] {
  if (measure(text) <= limit) return [text];
  const lines: string[] = [];
  let rest = text;
  for (let line = 0; line < 2; line += 1) {
    let end = 0;
    let high = rest.length;
    const suffix = line === 1 && measure(rest) > limit ? '\u2026' : '';
    while (end < high) {
      const middle = Math.ceil((end + high) / 2);
      if (measure(rest.slice(0, middle) + suffix) <= limit) end = middle;
      else high = middle - 1;
    }
    if (line === 0 && end < rest.length) {
      const space = rest.lastIndexOf(' ', end);
      if (space > 0) end = space;
    }
    lines.push(rest.slice(0, end).trimEnd() + suffix);
    rest = rest.slice(end).trimStart();
    if (rest === '') break;
  }
  return lines;
}

interface LegendSize {
  columns?: string;
  width?: number;
  lines?: ReadonlyMap<string, readonly string[]>;
}

interface LabelMeasurement {
  font: string;
  limit: number;
  width: number;
  lines: string[];
}

/** Measure all underlying labels/statistics, not the filtered or virtual DOM slice. */
export default function useLegendSizing(
  host: RefObject<HTMLElement>,
  items: readonly LegendItem[],
  horizontal: boolean
): LegendSize {
  const [size, setSize] = useState<LegendSize>({});
  const labelCache = useRef(new Map<string, LabelMeasurement>());
  useLayoutEffect(() => {
    const element = host.current;
    if (element === null || horizontal) {
      setSize(previous => (previous.width === undefined ? previous : {}));
      return undefined;
    }
    const canvas = document.createElement('canvas');
    const context = canvas.getContext('2d');
    if (context === null) throw new Error('LEGEND_MEASUREMENT_UNAVAILABLE');
    const measure = (): void => {
      const style = getComputedStyle(element);
      context.font = `${style.fontStyle} 500 ${style.fontSize} ${style.fontFamily}`;
      const width = (text: string): number => context.measureText(text).width;
      const labelLimit =
        parseFloat(style.getPropertyValue('--sn-legend-label-width')) || 160;
      const names = [
        ...new Set(items.flatMap(item => Object.keys(item.stats))),
      ];
      const labelFont = context.font;
      context.font = style.font;
      const stats = names.map(name =>
        Math.ceil(
          Math.max(
            width(name[0].toUpperCase() + name.slice(1)) * 0.8,
            ...items.map(item => width(item.stats[name] ?? ''))
          )
        )
      );
      context.font = labelFont;
      const overhead =
        16 +
        stats.reduce((sum, value) => sum + value, 0) +
        12 * (stats.length + 1) +
        16 +
        2 +
        16;
      const available = element.parentElement?.clientWidth;
      const limit = Math.min(
        labelLimit,
        available !== undefined && available > 0
          ? Math.max(24, available * 0.45 - overhead)
          : labelLimit
      );
      const labelWidth = Math.min(
        limit,
        Math.max(
          0,
          ...items.map(item => {
            const cached = labelCache.current.get(item.label);
            return cached?.font === labelFont
              ? cached.width
              : width(item.label) + 2;
          })
        )
      );
      const current = new Map<string, LabelMeasurement>();
      const lines = new Map(
        items.map(item => {
          const cached = labelCache.current.get(item.label);
          const measurement =
            cached?.font === labelFont && cached.limit === labelWidth
              ? cached
              : {
                  font: labelFont,
                  limit: labelWidth,
                  width: width(item.label) + 2,
                  lines: legendLines(item.label, labelWidth, width),
                };
          current.set(item.label, measurement);
          return [item.id, measurement.lines];
        })
      );
      labelCache.current = current;
      const columns = [
        '16px',
        `${Math.ceil(labelWidth)}px`,
        ...stats.map(value => `${value}px`),
      ].join(' ');
      // Button padding, shared grid gaps, border and reserved scrollbar gutter.
      const total = Math.ceil(labelWidth) + overhead;
      setSize(previous =>
        previous.columns === columns &&
        previous.width === total &&
        JSON.stringify([...(previous.lines ?? [])]) ===
          JSON.stringify([...lines])
          ? previous
          : { columns, width: total, lines }
      );
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    if (element.parentElement !== null) observer.observe(element.parentElement);
    return () => observer.disconnect();
  }, [host, items, horizontal]);
  return size;
}
