import type { ChartAxis } from './SonarRenderer';
import type { Viewport } from './Backend';
import type { Json } from '../spec/sonar-spec';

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
