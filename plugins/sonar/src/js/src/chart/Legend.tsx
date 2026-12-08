import { useEffect, useMemo, useRef, useState } from 'react';
import type { LegendItem } from './ChartInteractions';
import useLegendSizing from './useLegendSizing';
import { swatchSymbol } from './swatchSymbol';

/** Measured-cell windowing keeps a 500+ trace dictionary off the DOM hot path. */
export default function Legend({
  items,
  position,
  className,
  searchEnabled,
  search,
  setSearch,
  activate,
  highlight,
}: {
  items: readonly LegendItem[];
  position: string;
  className?: string;
  searchEnabled?: boolean;
  search: string;
  setSearch: (text: string) => void;
  activate: (id: string, isolate: boolean) => void;
  highlight: (id: string | undefined) => void;
}): JSX.Element {
  const showSearch = searchEnabled ?? (items.length > 10 || search !== '');
  const query = showSearch ? search : '';
  const [scroll, setScroll] = useState(0);
  const [cell, setCell] = useState({ extent: 32, visible: 8 });
  const list = useRef<HTMLDivElement>(null);
  const host = useRef<HTMLElement>(null);
  const horizontal = position === 'top' || position === 'bottom';
  const sharedHeaders = position === 'left' || position === 'right';
  const statNames = useMemo(
    () => [...new Set(items.flatMap(item => Object.keys(item.stats)))],
    [items]
  );
  const size = useLegendSizing(host, items, horizontal);
  const timers = useRef(new Map<string, ReturnType<typeof setTimeout>>());
  const filtered = useMemo(
    () =>
      items.filter(item =>
        item.label.toLocaleLowerCase().includes(query.toLocaleLowerCase())
      ),
    [items, query]
  );
  const virtual = filtered.length > 50;
  const statCount = statNames.length;
  const columns =
    size.columns ??
    (horizontal
      ? undefined
      : `16px fit-content(var(--sn-legend-label-width, 160px))${
          statCount === 0 ? '' : ` repeat(${statCount}, max-content)`
        }`);
  const start = virtual
    ? Math.max(
        0,
        Math.min(
          filtered.length - cell.visible,
          Math.floor(scroll / cell.extent) - 2
        )
      )
    : 0;
  useEffect(() => {
    if (!showSearch && search !== '') setSearch('');
  }, [showSearch, search, setSearch]);
  const rows = virtual
    ? filtered.slice(start, start + cell.visible + 4)
    : filtered;
  useEffect(() => {
    setScroll(0);
    if (list.current !== null) {
      list.current.scrollTop = 0;
      list.current.scrollLeft = 0;
    }
  }, [horizontal]);
  useEffect(() => {
    const element = list.current;
    const button = element?.querySelector('button');
    if (element === null || button === null || button === undefined) {
      return undefined;
    }
    const measure = (): void => {
      const bounds = button.getBoundingClientRect();
      const extent = horizontal ? bounds.width : bounds.height;
      if (extent <= 0) return;
      const visible = Math.max(
        1,
        Math.ceil(
          (horizontal ? element.clientWidth : element.clientHeight) / extent
        )
      );
      setCell(previous =>
        previous.extent === extent && previous.visible === visible
          ? previous
          : { extent, visible }
      );
    };
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    observer.observe(button);
    measure();
    return () => observer.disconnect();
  }, [horizontal, virtual, query, filtered.length]);
  useEffect(
    () => () => {
      timers.current.forEach(timer => clearTimeout(timer));
      timers.current.clear();
    },
    []
  );
  return (
    <aside
      ref={host}
      style={{ width: size.width }}
      className={`sonar-legend sonar-legend-${position} ${className ?? ''}`}
      data-sonar-chrome="legend"
      data-testid="sonar-legend"
      aria-label="Chart legend"
      data-virtual={virtual}
    >
      {showSearch && (
        <input
          aria-label="Search legend"
          placeholder="Search traces"
          value={search}
          onChange={event => {
            setSearch(event.target.value);
            setScroll(0);
          }}
        />
      )}
      {sharedHeaders && statCount > 0 && (
        <div className="sonar-legend-header" data-testid="sonar-legend-header">
          <div
            className="sonar-legend-items"
            style={{ gridTemplateColumns: columns }}
          >
            <div className="sonar-legend-header-row">
              <span />
              <span />
              {statNames.map(name => (
                <span key={name} className="sonar-legend-stat-name">
                  {name}
                </span>
              ))}
            </div>
          </div>
        </div>
      )}
      <div
        className="sonar-legend-list"
        ref={list}
        onScroll={event =>
          setScroll(
            horizontal
              ? event.currentTarget.scrollLeft
              : event.currentTarget.scrollTop
          )
        }
        key={query}
        role="list"
        aria-label={`${filtered.length} traces`}
      >
        <div
          style={
            virtual
              ? {
                  height: horizontal
                    ? 'var(--sn-legend-row-height, 40px)'
                    : filtered.length * cell.extent,
                  width: horizontal ? filtered.length * cell.extent : undefined,
                  position: 'relative',
                }
              : undefined
          }
        >
          <div
            className="sonar-legend-items"
            style={
              virtual
                ? {
                    position: 'absolute',
                    top: horizontal ? 0 : start * cell.extent,
                    left: horizontal ? start * cell.extent : 0,
                    right: horizontal ? undefined : 0,
                    gridTemplateColumns: columns,
                  }
                : {
                    gridTemplateColumns: columns,
                  }
            }
          >
            {rows.map(item => (
              <button
                key={item.id}
                type="button"
                data-testid="sonar-legend-item"
                aria-pressed={!item.hidden}
                title={item.label}
                onPointerEnter={() => highlight(item.id)}
                onPointerLeave={() => highlight(undefined)}
                onClick={event => {
                  const pending = timers.current.get(item.id);
                  if (pending !== undefined) clearTimeout(pending);
                  // Keyboard activation is immediate; defer mouse clicks to distinguish isolation.
                  if (event.detail === 0) activate(item.id, false);
                  else {
                    timers.current.set(
                      item.id,
                      setTimeout(() => {
                        timers.current.delete(item.id);
                        activate(item.id, false);
                      }, 220)
                    );
                  }
                }}
                onDoubleClick={() => {
                  const pending = timers.current.get(item.id);
                  if (pending !== undefined) clearTimeout(pending);
                  timers.current.delete(item.id);
                  activate(item.id, true);
                }}
              >
                <span
                  className="sonar-legend-swatch"
                  data-mark={item.swatch}
                  data-symbol={item.symbol}
                  style={{
                    backgroundColor: item.color,
                    backgroundImage: item.background,
                    maskImage:
                      item.symbol === undefined
                        ? undefined
                        : swatchSymbol(item.symbol).mask,
                    borderRadius: item.symbol === undefined ? undefined : 0,
                  }}
                />
                <span className="sonar-legend-label">
                  <span className="sonar-legend-label-line">
                    {size.lines?.get(item.id)?.[0] ?? item.label}
                  </span>
                  {size.lines?.get(item.id)?.[1] !== undefined && (
                    <span className="sonar-legend-label-line">
                      {size.lines.get(item.id)?.[1]}
                    </span>
                  )}
                </span>
                {(sharedHeaders
                  ? statNames.map(name => [name, item.stats[name] ?? ''])
                  : Object.entries(item.stats)
                ).map(([name, value]) => (
                  <span
                    key={name}
                    className="sonar-legend-stat"
                    title={`${name}: ${value}`}
                    aria-label={`${name}: ${value}`}
                  >
                    {!sharedHeaders && (
                      <span className="sonar-legend-stat-name">{name}</span>
                    )}
                    <span className="sonar-legend-stat-value">{value}</span>
                  </span>
                ))}
              </button>
            ))}
          </div>
        </div>
      </div>
    </aside>
  );
}
