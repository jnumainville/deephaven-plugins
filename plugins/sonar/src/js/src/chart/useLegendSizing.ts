import { useLayoutEffect, useState, type RefObject } from 'react';
import type { LegendItem } from './ChartInteractions';

/** Measure all underlying labels/statistics, not the filtered or virtual DOM slice. */
export default function useLegendSizing(
  host: RefObject<HTMLElement>,
  items: readonly LegendItem[],
  horizontal: boolean
): { columns?: string; width?: number } {
  const [size, setSize] = useState<{ columns?: string; width?: number }>({});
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
      context.font = style.font;
      const width = (text: string): number => context.measureText(text).width;
      const labelLimit =
        parseFloat(style.getPropertyValue('--sn-legend-label-width')) || 160;
      const labelWidth = Math.min(
        labelLimit,
        Math.max(0, ...items.map(item => width(item.label)))
      );
      const names = [
        ...new Set(items.flatMap(item => Object.keys(item.stats))),
      ];
      const stats = names.map(name =>
        Math.ceil(
          Math.max(
            width(name[0].toUpperCase() + name.slice(1)) * 0.8,
            ...items.map(item => width(item.stats[name] ?? ''))
          )
        )
      );
      const columns = [
        '16px',
        `${Math.ceil(labelWidth)}px`,
        ...stats.map(value => `${value}px`),
      ].join(' ');
      // Button padding, shared grid gaps, border and reserved scrollbar gutter.
      const total =
        16 +
        Math.ceil(labelWidth) +
        stats.reduce((sum, value) => sum + value, 0) +
        12 * (stats.length + 1) +
        16 +
        2 +
        16;
      setSize(previous =>
        previous.columns === columns && previous.width === total
          ? previous
          : { columns, width: total }
      );
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, [host, items, horizontal]);
  return size;
}
