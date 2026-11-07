import type { ChartAxis } from '../render/SonarRenderer';
import type { SonarTheme, Viewport } from '../render/Backend';
import type { Tick } from './ticks';

export interface AxisChrome extends ChartAxis {
  readonly ticks: readonly Tick[];
}

/** DOM chrome snapshot, published only when labels, layout, or theme change. */
export interface ChartChrome {
  readonly width: number;
  readonly height: number;
  readonly axes: readonly AxisChrome[];
  readonly viewport: Viewport;
  readonly theme: SonarTheme;
}

/** Render bounded DOM labels/grid chrome above the WebGPU mark canvas. */
export default function Axes({
  axes,
  viewport,
  width,
  height,
  theme,
}: {
  axes: readonly AxisChrome[];
  viewport: Viewport;
  width: number;
  height: number;
  theme: SonarTheme;
}): JSX.Element {
  const primary = new Set<string>();
  return (
    <svg
      className="sonar-axes"
      width={width}
      height={height}
      aria-label="Chart axes"
      style={{ color: theme.foreground, font: theme.font }}
    >
      {axes.map(axis => {
        const horizontal = axis.dimension === 'x';
        const outward = axis.side === 'left' || axis.side === 'top' ? -1 : 1;
        const edge = horizontal
          ? viewport.y +
            (axis.side === 'top' ? 0 : viewport.height) +
            outward * axis.offset
          : viewport.x +
            (axis.side === 'left' ? 0 : viewport.width) +
            outward * axis.offset;
        const { ticks } = axis;
        let anchor: 'middle' | 'end' | 'start' = 'middle';
        if (!horizontal) anchor = axis.side === 'left' ? 'end' : 'start';
        const grid = !primary.has(axis.dimension);
        primary.add(axis.dimension);
        return (
          <g key={axis.id} data-testid={`axis-${axis.id}`}>
            <line
              x1={horizontal ? viewport.x : edge}
              x2={horizontal ? viewport.x + viewport.width : edge}
              y1={horizontal ? edge : viewport.y}
              y2={horizontal ? edge : viewport.y + viewport.height}
              stroke="currentColor"
            />
            {ticks.map(tick => {
              const x = horizontal
                ? viewport.x + tick.position * viewport.width
                : edge;
              const y = horizontal
                ? edge
                : viewport.y + (1 - tick.position) * viewport.height;
              return (
                <g key={tick.position}>
                  {grid && (
                    <line
                      data-testid="sonar-grid-line"
                      x1={horizontal ? x : viewport.x}
                      x2={horizontal ? x : viewport.x + viewport.width}
                      y1={horizontal ? viewport.y : y}
                      y2={horizontal ? viewport.y + viewport.height : y}
                      stroke={theme.grid}
                      strokeOpacity={0.55}
                    />
                  )}
                  <text
                    x={horizontal ? x : x + outward * 8}
                    y={horizontal ? y + outward * 18 : y}
                    textAnchor={anchor}
                    dominantBaseline="middle"
                    fill="currentColor"
                  >
                    {tick.label}
                  </text>
                </g>
              );
            })}
          </g>
        );
      })}
    </svg>
  );
}
