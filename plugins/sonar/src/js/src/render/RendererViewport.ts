import { getOrThrow } from '@deephaven/utils';
import type { ChartAxis } from './SonarRenderer';
import type { Viewport } from './Backend';
import type { Json } from '../spec/sonar-spec';
import type { AxisScale } from './AxisScale';

export interface ChromeMeasurements {
  readonly toolbarHeight?: number;
  readonly legendWidth: number;
  readonly legendHeight: number;
  readonly lastWidth: number;
  readonly colorbarWidth: number;
}

/** Reserve docked chrome once; inside legends deliberately overlay the plot. */
export function rendererViewport(
  axes: readonly ChartAxis[],
  colorbars: number,
  legend: Json | undefined,
  width: number,
  height: number,
  measured?: ChromeMeasurements
): Viewport {
  const margins = { left: 12, right: 12, top: 12, bottom: 12 };
  for (const axis of axes) {
    margins[axis.side] = Math.max(
      margins[axis.side],
      axis.offset + (axis.dimension === 'x' ? 44 : 64)
    );
  }

  margins.top += measured?.toolbarHeight ?? 0;
  margins.right +=
    (measured?.colorbarWidth ?? colorbars * 80) + (measured?.lastWidth ?? 0);
  const legendWidth = measured?.legendWidth ?? 180;
  const legendHeight = measured?.legendHeight ?? 100;
  if (legend === undefined || legend === 'right') margins.right += legendWidth;
  else if (legend === 'left') margins.left += legendWidth;
  else if (legend === 'top') margins.top += legendHeight;
  else if (legend === 'bottom') margins.bottom += legendHeight;
  return {
    x: margins.left,
    y: margins.top,
    width: Math.max(0, width - margins.left - margins.right),
    height: Math.max(0, height - margins.top - margins.bottom),
  };
}

/** Align shared plot edges when their layout tiles occupy the same row or column. */
export function alignSharedViewports(
  areas: Map<string, Viewport>,
  plots: Map<string, Viewport>,
  axes: readonly ChartAxis[]
): void {
  const shared = new Map<AxisScale, ChartAxis[]>();
  for (const axis of axes) {
    const peers = shared.get(axis.scale) ?? [];
    peers.push(axis);
    shared.set(axis.scale, peers);
  }
  for (const peers of shared.values()) {
    const spans = new Map<string, ChartAxis[]>();
    for (const axis of peers) {
      if (axis.pane === undefined) continue;
      const area = getOrThrow(areas, axis.pane);
      const key = JSON.stringify(
        axis.dimension === 'x' ? [area.x, area.width] : [area.y, area.height]
      );
      const aligned = spans.get(key) ?? [];
      aligned.push(axis);
      spans.set(key, aligned);
    }
    for (const aligned of spans.values()) {
      let before = 0;
      let after = 0;
      for (const axis of aligned) {
        const area = getOrThrow(areas, axis.pane ?? '');
        const plot = getOrThrow(plots, axis.pane ?? '');
        if (axis.dimension === 'x') {
          before = Math.max(before, plot.x - area.x);
          after = Math.max(after, area.x + area.width - plot.x - plot.width);
        } else {
          before = Math.max(before, plot.y - area.y);
          after = Math.max(after, area.y + area.height - plot.y - plot.height);
        }
      }
      for (const axis of aligned) {
        const pane = axis.pane ?? '';
        const area = getOrThrow(areas, pane);
        const plot = getOrThrow(plots, pane);
        plots.set(
          pane,
          axis.dimension === 'x'
            ? {
                ...plot,
                x: area.x + before,
                width: Math.max(0, area.width - before - after),
              }
            : {
                ...plot,
                y: area.y + before,
                height: Math.max(0, area.height - before - after),
              }
        );
      }
    }
  }
}
