/* eslint jsx-a11y/no-noninteractive-tabindex: ["error", { "roles": ["tooltip"] }] */
import { useLayoutEffect, useId, useRef, useState } from 'react';
import type { Json } from '../spec/sonar-spec';
import type { InteractionChrome } from './ChartInteractions';
import type { ChartChrome } from './Axes';
import { tooltipText } from './HitValues';
import type { TickFormatter } from './ChartController';
import { scaleValue } from '../render/AxisScale';
import { wallValue } from '../render/CalendarScale';
import { uncovered } from '../render/PaneLayout';
import { swatchSymbol } from './swatchSymbol';

export default function HoverOverlay({
  state,
  chrome,
  crosshair,
  tooltip,
  unified = false,
  anchor,
  side,
  template,
  className,
  format,
}: {
  state: InteractionChrome;
  chrome: ChartChrome;
  crosshair: boolean | 'all';
  tooltip: boolean;
  unified?: boolean;
  anchor?: Json;
  side?: Json;
  template?: string;
  className?: string;
  format: TickFormatter;
}): JSX.Element {
  const { pointer, hits } = state;
  const clipId = useId();
  const tooltipRef = useRef<HTMLDivElement>(null);
  const [scrollable, setScrollable] = useState(false);
  const [tooltipSize, setTooltipSize] = useState({ width: 220, height: 0 });
  const visible = pointer !== undefined;
  const activeAxes = chrome.axes.filter(
    axis => pointer?.pane === undefined || axis.pane === pointer.pane
  );
  const v = activeAxes[0]?.viewport ?? chrome.viewport;
  const first = hits[0];
  let anchorX =
    first === undefined ? pointer?.x ?? v.x : v.x + first.x * v.width;
  let anchorY =
    first === undefined ? pointer?.y ?? v.y : v.y + (1 - first.y) * v.height;
  if (anchor === 'pointer' || (anchor == null && unified)) {
    anchorX = pointer?.x ?? anchorX;
    anchorY = pointer?.y ?? anchorY;
  } else if (anchor === 'pane') anchorY = v.y;
  let left = anchorX + 12;
  let top = anchorY + 12;
  if (
    side === 'left' ||
    (side == null && left + tooltipSize.width > chrome.width)
  ) {
    left = anchorX - tooltipSize.width - 12;
  }
  if (side === 'top') top = anchorY - tooltipSize.height - 12;
  else if (top + tooltipSize.height > chrome.height) {
    top = anchorY - tooltipSize.height - 12;
  }
  left = Math.max(0, Math.min(left, chrome.width - tooltipSize.width));
  top = Math.max(0, Math.min(top, chrome.height - tooltipSize.height));
  useLayoutEffect(() => {
    const element = tooltipRef.current;
    if (element === null) return undefined;
    /** Only overflowing lists need to intercept the pointer for scrolling. */
    const measure = (): void => {
      setScrollable(element.scrollHeight > element.clientHeight);
      const rect = element.getBoundingClientRect();
      setTooltipSize(previous =>
        previous.width === rect.width && previous.height === rect.height
          ? previous
          : { width: rect.width, height: rect.height }
      );
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, [hits, visible, state.loading, chrome.height, chrome.width]);
  return (
    <>
      {state.linked.length > 0 && (
        <svg
          className="sonar-crosshair sonar-linked-crosshair"
          width={chrome.width}
          height={chrome.height}
          aria-hidden="true"
        >
          {state.linked.map(line => (
            <line
              key={`${line.pane}/${line.axis}`}
              data-testid="sonar-linked-crosshair"
              x1={line.dimension === 'x' ? line.position : line.viewport.x}
              x2={
                line.dimension === 'x'
                  ? line.position
                  : line.viewport.x + line.viewport.width
              }
              y1={line.dimension === 'x' ? line.viewport.y : line.position}
              y2={
                line.dimension === 'x'
                  ? line.viewport.y + line.viewport.height
                  : line.position
              }
            />
          ))}
        </svg>
      )}
      {pointer !== undefined && crosshair !== false && (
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
            {crosshair === 'all' ? (
              hits.map(hit => {
                const x = v.x + hit.x * v.width;
                const y = v.y + (1 - hit.y) * v.height;
                return (
                  <g
                    key={`${hit.layer}/${hit.row}`}
                    data-testid="sonar-tracking-point"
                  >
                    <line x1={x} x2={x} y1={v.y} y2={v.y + v.height} />
                    <line x1={v.x} x2={v.x + v.width} y1={y} y2={y} />
                    <circle
                      cx={x}
                      cy={y}
                      r={4}
                      style={{
                        fill: hit.swatch?.color ?? chrome.theme.foreground,
                        stroke: chrome.theme.foreground,
                        strokeDasharray: 'none',
                      }}
                    />
                  </g>
                );
              })
            ) : (
              <>
                <line
                  x1={pointer.x}
                  x2={pointer.x}
                  y1={v.y}
                  y2={v.y + v.height}
                />
                <line
                  x1={v.x}
                  x2={v.x + v.width}
                  y1={pointer.y}
                  y2={pointer.y}
                />
              </>
            )}
            {activeAxes
              .filter(axis => axis.visible !== false)
              .map(axis => {
                const points =
                  crosshair === 'all'
                    ? [
                        ...new Map(
                          hits
                            .filter(hit => hit.pane === axis.pane)
                            .map(hit => [
                              axis.dimension === 'x' ? hit.x : hit.y,
                              {
                                x: v.x + hit.x * v.width,
                                y: v.y + (1 - hit.y) * v.height,
                                label: hit.labels[axis.dimension],
                              },
                            ])
                        ).values(),
                      ]
                    : [{ ...pointer, label: undefined }];
                return points.map(point => {
                  const fraction =
                    axis.dimension === 'x'
                      ? (point.x - v.x) / v.width
                      : 1 - (point.y - v.y) / v.height;
                  const value = scaleValue(
                    axis.scale,
                    axis.scale.min +
                      fraction * (axis.scale.max - axis.scale.min)
                  );
                  const label =
                    axis.scale.type === 'category'
                      ? axis.categories[Math.round(Number(value))] ?? ''
                      : format(axis, wallValue(axis.scale, value));
                  return (
                    <text
                      key={`${axis.id}/${point.x}/${point.y}`}
                      x={axis.dimension === 'x' ? point.x + 3 : v.x + 3}
                      y={
                        axis.dimension === 'x'
                          ? v.y + v.height + 14
                          : point.y - 4
                      }
                    >
                      {point.label ?? label}
                    </text>
                  );
                });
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
              left,
              top,
              visibility: tooltipSize.height === 0 ? 'hidden' : undefined,
              maxHeight: Math.min(240, chrome.height),
              maxWidth: Math.min(320, chrome.width),
            }}
          >
            {state.loading && <div role="status">Preparing hover index...</div>}
            {hits.map(hit => {
              const { swatch } = hit;
              return (
                <div
                  key={`${hit.layer}/${hit.row}`}
                  data-testid="sonar-tooltip-trace"
                >
                  <span
                    className="sonar-tooltip-swatch"
                    aria-hidden="true"
                    data-mark={swatch?.mark}
                    data-symbol={swatch?.symbol}
                    style={{
                      backgroundColor: swatch?.color,
                      maskImage:
                        swatch?.symbol === undefined
                          ? undefined
                          : swatchSymbol(swatch.symbol).mask,
                      borderRadius:
                        swatch?.symbol === undefined ? undefined : 0,
                    }}
                  />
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
              );
            })}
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
