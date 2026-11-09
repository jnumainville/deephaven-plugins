/* eslint jsx-a11y/no-noninteractive-tabindex: ["error", { "roles": ["tooltip"] }] */
import { useEffect, useId, useRef, useState } from 'react';
import type { InteractionChrome } from './ChartInteractions';
import type { ChartChrome } from './Axes';
import { tooltipText } from './HitValues';
import type { TickFormatter } from './ChartController';
import { scaleValue } from '../render/AxisScale';
import { wallValue } from '../render/CalendarScale';
import { uncovered } from '../render/PaneLayout';

export default function HoverOverlay({
  state,
  chrome,
  crosshair,
  tooltip,
  unified = false,
  template,
  className,
  format,
}: {
  state: InteractionChrome;
  chrome: ChartChrome;
  crosshair: boolean;
  tooltip: boolean;
  unified?: boolean;
  template?: string;
  className?: string;
  format: TickFormatter;
}): JSX.Element {
  const { pointer, hits } = state;
  const clipId = useId();
  const tooltipRef = useRef<HTMLDivElement>(null);
  const [scrollable, setScrollable] = useState(false);
  const visible = pointer !== undefined;
  const activeAxes = chrome.axes.filter(
    axis => pointer?.pane === undefined || axis.pane === pointer.pane
  );
  const v = activeAxes[0]?.viewport ?? chrome.viewport;
  const first = hits[0];
  const anchorX =
    first === undefined ? pointer?.x ?? v.x : v.x + first.x * v.width;
  let anchorY =
    first === undefined ? pointer?.y ?? v.y : v.y + (1 - first.y) * v.height;
  if (unified) anchorY = v.y;
  useEffect(() => {
    const element = tooltipRef.current;
    if (element === null) return undefined;
    /** Only overflowing lists need to intercept the pointer for scrolling. */
    const measure = (): void =>
      setScrollable(element.scrollHeight > element.clientHeight);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, [hits, visible, state.loading, chrome.height]);
  return (
    <>
      {pointer !== undefined && crosshair && (
        <svg
          className="sonar-crosshair"
          width={chrome.width}
          height={chrome.height}
          aria-hidden="true"
        >
          <defs>
            <clipPath id={clipId}>
              {uncovered(
                { x: 0, y: 0, width: chrome.width, height: chrome.height },
                activeAxes[0]?.occlusions ?? []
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
          </defs>
          <g clipPath={`url(#${clipId})`}>
            <line x1={pointer.x} x2={pointer.x} y1={v.y} y2={v.y + v.height} />
            <line x1={v.x} x2={v.x + v.width} y1={pointer.y} y2={pointer.y} />
            {activeAxes
              .filter(axis => axis.visible !== false)
              .map(axis => {
                const fraction =
                  axis.dimension === 'x'
                    ? (pointer.x - v.x) / v.width
                    : 1 - (pointer.y - v.y) / v.height;
                const value = scaleValue(
                  axis.scale,
                  axis.scale.min + fraction * (axis.scale.max - axis.scale.min)
                );
                const label =
                  axis.scale.type === 'category'
                    ? axis.categories[Math.round(Number(value))] ?? ''
                    : format(axis, wallValue(axis.scale, value));
                return (
                  <text
                    key={axis.id}
                    x={axis.dimension === 'x' ? pointer.x + 3 : v.x + 3}
                    y={
                      axis.dimension === 'x'
                        ? v.y + v.height + 14
                        : pointer.y - 4
                    }
                  >
                    {label}
                  </text>
                );
              })}
          </g>
        </svg>
      )}
      {pointer !== undefined &&
        tooltip &&
        (hits.length > 0 || state.loading) && (
          <div
            ref={tooltipRef}
            className={`sonar-tooltip ${className ?? ''}`}
            role="tooltip"
            data-sonar-chrome="tooltip"
            tabIndex={scrollable ? 0 : undefined}
            data-scrollable={scrollable}
            aria-label="Chart hover details"
            data-testid="sonar-tooltip"
            style={{
              left: Math.min(anchorX + 12, Math.max(0, chrome.width - 220)),
              top: Math.min(anchorY + 8, Math.max(0, chrome.height - 240)),
              maxHeight: Math.min(240, chrome.height),
            }}
          >
            {state.loading && <div role="status">Preparing hover index...</div>}
            {hits.map(hit => (
              <div
                key={`${hit.layer}/${hit.row}`}
                data-testid="sonar-tooltip-trace"
              >
                {template === undefined ? (
                  <>
                    <strong>{hit.label}</strong>
                    {Object.entries(hit.labels).map(([name, value]) => (
                      <div key={name}>
                        {name}: {value}
                      </div>
                    ))}
                  </>
                ) : (
                  tooltipText(template, hit)
                )}
              </div>
            ))}
          </div>
        )}
      {state.items.some(item => item.last !== undefined) && (
        <svg
          className="sonar-last-values"
          width={chrome.width}
          height={chrome.height}
          aria-label="Last values"
        >
          {state.items
            .filter(
              item =>
                !item.hidden &&
                item.last !== undefined &&
                item.last.y >= 0 &&
                item.last.y <= 1
            )
            .map(item => {
              const axes = chrome.axes.filter(
                axis =>
                  item.last?.pane === undefined || axis.pane === item.last.pane
              );
              const viewport = axes[0]?.viewport ?? chrome.viewport;
              const right = Math.max(
                0,
                ...axes
                  .filter(axis => axis.side === 'right')
                  .map(axis => axis.offset + 64)
              );
              return (
                <text
                  key={item.id}
                  x={viewport.x + viewport.width + right + 3}
                  y={viewport.y + (1 - (item.last?.y ?? 0)) * viewport.height}
                  fill={item.color}
                >
                  {item.last?.label}
                </text>
              );
            })}
        </svg>
      )}
    </>
  );
}
