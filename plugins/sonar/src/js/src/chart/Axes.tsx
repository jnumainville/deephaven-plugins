import { useId } from 'react';
import type { ChartAxis } from '../render/SonarRenderer';
import { uncovered } from '../render/PaneLayout';
import type { SonarTheme, Viewport } from '../render/Backend';
import type { Tick } from './ticks';
import type { Colorbar } from './Colorbars';
import type { StreamingControl } from '../render/StreamingAxis';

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
  readonly streaming?: readonly StreamingControl[];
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
  const backdrops = new Set<string>();
  return (
    <svg
      className="sonar-grid"
      width={width}
      height={height}
      aria-hidden="true"
    >
      {axes.flatMap(axis => {
        const key = `${axis.pane ?? ''}/${axis.dimension}`;
        const grid = !primary.has(key);
        primary.add(key);
        const v = axis.viewport ?? viewport;
        const horizontal = axis.dimension === 'x';
        const sessions = (axis.sessions ?? []).map(session => (
          <rect
            key={`${axis.id}/session/${session.start}`}
            data-testid="sonar-session-band"
            x={horizontal ? v.x + session.start * v.width : v.x}
            y={horizontal ? v.y : v.y + (1 - session.end) * v.height}
            width={
              horizontal ? (session.end - session.start) * v.width : v.width
            }
            height={
              horizontal ? v.height : (session.end - session.start) * v.height
            }
            fill={theme.foreground}
            fillOpacity={session.alternate ? 0.055 : 0}
          />
        ));
        const lines = (grid ? axis.ticks : []).map(tick => {
          const x = v.x + tick.position * v.width;
          const y = v.y + (1 - tick.position) * v.height;
          return (
            <line
              key={`${axis.id}/${tick.position}`}
              data-testid="sonar-grid-line"
              x1={horizontal ? x : v.x}
              x2={horizontal ? x : v.x + v.width}
              y1={horizontal ? v.y : y}
              y2={horizontal ? v.y + v.height : y}
              stroke={theme.grid}
              strokeOpacity={0.55}
            />
          );
        });
        if (axis.backdrop === undefined || backdrops.has(axis.pane ?? '')) {
          return [...sessions, ...lines];
        }
        backdrops.add(axis.pane ?? '');
        return [
          <rect
            key={`${axis.pane}/background`}
            data-testid="sonar-inset-background"
            x={axis.backdrop.x}
            y={axis.backdrop.y}
            width={axis.backdrop.width}
            height={axis.backdrop.height}
            fill={`rgba(${theme.background
              .slice(0, 3)
              .map(value => value * 255)
              .join(',')},1)`}
            stroke={theme.foreground}
            strokeOpacity={0.25}
          />,
          ...sessions,
          ...lines,
        ];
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
  const clipPrefix = useId();
  return (
    <svg
      className={`sonar-axes ${className ?? ''}`}
      width={width}
      height={height}
      aria-label="Chart axes"
      style={{ color: theme.foreground, font: theme.font }}
    >
      <defs>
        {axes.map(
          (axis, index) =>
            (axis.occlusions?.length ?? 0) > 0 && (
              <clipPath id={`${clipPrefix}-${index}`} key={axis.id}>
                {uncovered(
                  { x: 0, y: 0, width, height },
                  axis.occlusions ?? []
                ).map(rect => (
                  <rect
                    key={`${rect.x}/${rect.y}/${rect.width}/${rect.height}`}
                    x={rect.x}
                    y={rect.y}
                    width={rect.width}
                    height={rect.height}
                  />
                ))}
              </clipPath>
            )
        )}
      </defs>
      {axes
        .filter(axis => axis.visible !== false)
        .map(axis => {
          const v = axis.viewport ?? viewport;
          const horizontal = axis.dimension === 'x';
          const outward = axis.side === 'left' || axis.side === 'top' ? -1 : 1;
          const edge = horizontal
            ? v.y + (axis.side === 'top' ? 0 : v.height) + outward * axis.offset
            : v.x +
              (axis.side === 'left' ? 0 : v.width) +
              outward * axis.offset;
          const { ticks } = axis;
          let anchor: 'middle' | 'end' | 'start' = 'middle';
          if (!horizontal) anchor = axis.side === 'left' ? 'end' : 'start';
          return (
            <g
              key={axis.id}
              data-testid={`axis-${axis.id}`}
              data-sonar-axis={axis.id}
              data-sonar-pane={axis.pane}
              data-sonar-chrome
              clipPath={
                (axis.occlusions?.length ?? 0) > 0
                  ? `url(#${clipPrefix}-${axes.indexOf(axis)})`
                  : undefined
              }
            >
              <rect
                x={horizontal ? v.x : edge - 24}
                y={horizontal ? edge - 18 : v.y}
                width={horizontal ? v.width : 48}
                height={horizontal ? 36 : v.height}
                fill="transparent"
                style={{
                  pointerEvents: 'all',
                  cursor: horizontal ? 'ew-resize' : 'ns-resize',
                }}
              />
              <line
                x1={horizontal ? v.x : edge}
                x2={horizontal ? v.x + v.width : edge}
                y1={horizontal ? edge : v.y}
                y2={horizontal ? edge : v.y + v.height}
                stroke="currentColor"
              />
              {ticks.map(tick => {
                const x = horizontal ? v.x + tick.position * v.width : edge;
                const y = horizontal
                  ? edge
                  : v.y + (1 - tick.position) * v.height;
                return (
                  <g key={tick.position}>
                    <text
                      x={horizontal ? x + (tick.offset ?? 0) : x + outward * 8}
                      y={horizontal ? y + outward * 18 : y}
                      textAnchor={anchor}
                      dominantBaseline="middle"
                      fill="currentColor"
                    >
                      {tick.label}
                    </text>
                    {tick.context !== undefined && (
                      <text
                        x={horizontal ? v.x : edge + outward * 8}
                        y={horizontal ? edge + outward * 34 : v.y - 12}
                        textAnchor={horizontal ? 'start' : anchor}
                        fill="currentColor"
                        fontSize="0.85em"
                        data-testid="axis-context"
                      >
                        {tick.context}
                      </text>
                    )}
                  </g>
                );
              })}
            </g>
          );
        })}
    </svg>
  );
}
