import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  useAppSelector,
  useDashboardId,
  useDhId,
  useLayoutManager,
  usePanelId,
} from '@deephaven/dashboard';
import {
  getColumnSelectionValidatorForDashboard,
  useDashboardColumnFilters,
} from '@deephaven/dashboard-core-plugins';
import type { SonarModel } from '../model/SonarModel';
import type { FilterColumn } from '../model/ViewMessages';
import {
  linkValueText,
  mergeFilterValues,
  type LinkValues,
} from './FilterValues';
import {
  emitLinkPointSelected,
  emitRegisterLinkTarget,
  type LinkFilterMap,
} from './LinkerEvents';

/**
 * Connect one figure's declared filter columns to its dashboard.
 *
 * Publishes the columns to input filters, registers the panel as a linker target, and
 * shows column buttons while the linker is picking an end point. Every change sends the
 * merged value set to the server; only mounted inside a dashboard.
 */
export default function DashboardFilters({
  model,
  columns,
}: {
  model: SonarModel;
  columns: readonly FilterColumn[];
}): JSX.Element | null {
  const { eventHub } = useLayoutManager();
  const dashboardId = useDashboardId();
  const dhId = useDhId();
  const panelId = usePanelId();
  const inputs = useDashboardColumnFilters(columns);
  const [links, setLinks] = useState<LinkValues>(new Map());
  const buttons = useRef(new Map<string, HTMLButtonElement>());
  const root = useRef<HTMLDivElement>(null);

  useEffect(() => {
    model.setFilters(mergeFilterValues(columns, inputs, links));
  }, [model, columns, inputs, links]);

  const getValidator = useCallback(
    (state: Parameters<typeof getColumnSelectionValidatorForDashboard>[0]) =>
      getColumnSelectionValidatorForDashboard(state, dashboardId),
    [dashboardId]
  );
  const validator = useAppSelector(getValidator);
  const picking = useMemo(
    () =>
      validator == null || dhId == null
        ? []
        : columns.filter(column =>
            validator(dhId, column, { type: 'chartLink' })
          ),
    [columns, validator, dhId]
  );

  useEffect(() => {
    if (panelId == null || dhId == null) return undefined;
    emitRegisterLinkTarget(eventHub, dhId, {
      /** Point links at the column's picker button, or the panel's top center. */
      getCoordinates: (name: string) => {
        const rect = (
          buttons.current.get(name) ?? root.current?.parentElement
        )?.getBoundingClientRect();
        if (rect === undefined || rect.width <= 0) return null;
        return buttons.current.has(name)
          ? [rect.left + rect.width / 2, rect.bottom]
          : [rect.left + rect.width / 2, rect.top];
      },
      /** Replace linked values for the columns in this selection event. */
      setFilterValues: (map: LinkFilterMap) =>
        setLinks(previous => {
          const next = new Map(previous);
          map.forEach(({ filterList }, name) => {
            next.set(name, linkValueText(filterList[0]?.value));
          });
          return next;
        }),
      /** Drop one linked value, falling back to any input filter on it. */
      unsetFilterValue: (name: string) =>
        setLinks(previous => {
          const next = new Map(previous);
          next.delete(name);
          return next;
        }),
      panelId,
    });
    return () => emitRegisterLinkTarget(eventHub, dhId, null);
  }, [eventHub, dhId, panelId]);

  if (picking.length === 0) return <div ref={root} hidden />;
  return (
    <div ref={root} className="sonar-link-picker" data-sonar-chrome>
      {picking.map(column => (
        <button
          key={column.name}
          type="button"
          ref={element => {
            if (element === null) buttons.current.delete(column.name);
            else buttons.current.set(column.name, element);
          }}
          onClick={() => {
            if (dhId !== null) {
              emitLinkPointSelected(eventHub, dhId, column, {
                type: 'chartLink',
              });
            }
          }}
        >
          {column.name}
        </button>
      ))}
    </div>
  );
}
