import type { ChartAxis } from '../render/SonarRenderer';
import type { SonarTheme, Viewport } from '../render/Backend';
import type { Tick } from './ticks';
import type { Colorbar } from './Colorbars';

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
  readonly colorbars?: readonly Colorbar[];
}

/** Draw gridlines beneath the transparent mark canvas, once per dimension. */
export function Grid({
  axes,
  viewport,
  width,
  height,
  theme,
}: Omit<ChartChrome, 'colorbars'>): JSX.Element {
  const primary = new Set<string>();
  return (
    <svg
      className="sonar-grid"
      width={width}
      height={height}
      aria-hidden="true"
    >
      {axes.flatMap(axis => {
        if (primary.has(axis.dimension)) return [];
        primary.add(axis.dimension);
        const horizontal = axis.dimension === 'x';
        return axis.ticks.map(tick => {
          const x = viewport.x + tick.position * viewport.width;
          const y = viewport.y + (1 - tick.position) * viewport.height;
          return (
            <line
              key={`${axis.id}/${tick.position}`}
              data-testid="sonar-grid-line"
              x1={horizontal ? x : viewport.x}
              x2={horizontal ? x : viewport.x + viewport.width}
              y1={horizontal ? viewport.y : y}
              y2={horizontal ? viewport.y + viewport.height : y}
              stroke={theme.grid}
              strokeOpacity={0.55}
            />
          );
        });
      })}
    </svg>
  );
}

/** Render bounded axis borders and labels above the WebGPU mark canvas. */
export default function Axes({
  axes,
  viewport,
  width,
  height,
  theme,
  className,
}: {
  axes: readonly AxisChrome[];
  viewport: Viewport;
  width: number;
  height: number;
  theme: SonarTheme;
  className?: string;
}): JSX.Element {
  return (
    <svg
      className={`sonar-axes ${className ?? ''}`}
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
        return (
          <g
            key={axis.id}
            data-testid={`axis-${axis.id}`}
            data-sonar-axis={axis.id}
            data-sonar-chrome
          >
            <rect
              x={horizontal ? viewport.x : edge - 24}
              y={horizontal ? edge - 18 : viewport.y}
              width={horizontal ? viewport.width : 48}
              height={horizontal ? 36 : viewport.height}
              fill="transparent"
              style={{
                pointerEvents: 'all',
                cursor: horizontal ? 'ew-resize' : 'ns-resize',
              }}
            />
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
