import { useEffect, useMemo, useState } from 'react';
import { useApi } from '@deephaven/jsapi-bootstrap';
import type { WidgetComponentProps } from '@deephaven/plugin';
import { SonarModel, type ModelState } from './model/SonarModel';
import type { WidgetHandle } from './transport/jsapi/JsApiEvents';
import SonarChart from './chart/SonarChart';
import type { ViewState } from './chart/ViewState';
import type { FilterState } from './model/ViewMessages';
import DashboardFilters from './dashboard/DashboardFilters';

/** Explain why a filtered figure shows no data: a gating column or a rejected value. */
function FilterStatus({
  filters,
}: {
  filters: FilterState;
}): JSX.Element | null {
  if (filters.error !== undefined) {
    return (
      <div className="sonar-filter-status" data-sonar-chrome role="alert">
        Filter rejected: {filters.error}
      </div>
    );
  }
  if (filters.missing.length === 0) return null;
  return (
    <div className="sonar-filter-status" data-sonar-chrome role="status">
      Waiting for filter: {filters.missing.join(', ')}
    </div>
  );
}

/**
 * Own one widget/model and mount the chart only after both initial snapshots arrive.
 *
 * Inside a dashboard (`dashboard`), declared filter columns also join input filters and
 * the linker; filter status overlays the chart either way.
 */
export default function SonarView({
  fetch,
  savedView,
  saveView,
  dashboard = false,
}: WidgetComponentProps<WidgetHandle> & {
  savedView?: ViewState;
  saveView?: (view: ViewState) => void;
  dashboard?: boolean;
}): JSX.Element {
  const api = useApi();
  const [readyModel, setReadyModel] = useState<SonarModel>();
  const [state, setState] = useState<ModelState>({
    status: 'loading',
    rows: 0,
    keys: 0,
  });
  const [filters, setFilters] = useState<FilterState>();
  useEffect(() => readyModel?.subscribeFilters(setFilters), [readyModel]);
  const columnSignature = JSON.stringify(filters?.columns ?? []);
  const filterColumns = useMemo(
    () => filters?.columns ?? [],
    // Keep one array per declared column set so dashboard registrations stay stable.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [columnSignature]
  );
  useEffect(() => {
    let cancelled = false;
    let model: SonarModel | undefined;
    let unsubscribe: (() => void) | undefined;
    setState({ status: 'loading', rows: 0, keys: 0 });
    setReadyModel(undefined);
    /** Own the asynchronous widget fetch, including unmounts and initialization errors. */
    async function connect(): Promise<void> {
      try {
        const widget = await fetch();
        if (cancelled) {
          widget.close();
          return;
        }
        const parameters = new URLSearchParams(window.location.search);
        const benchmarking = parameters.has('sonarBenchmark');
        const interval = benchmarking
          ? parameters.get('sonarBenchmarkInterval')
          : null;
        model = new SonarModel(
          api,
          widget,
          undefined,
          interval === null ? undefined : Number(interval)
        );
        model.performance.enabled = benchmarking;
        const current = model;
        unsubscribe = model.subscribe(next => {
          setState(next);
          if (next.status === 'ready') setReadyModel(current);
        });
        await model.start();
      } catch (error) {
        if (!cancelled) {
          setState({
            status: 'error',
            rows: 0,
            keys: 0,
            error: error instanceof Error ? error : new Error(String(error)),
          });
        }
      }
    }
    connect();
    return () => {
      cancelled = true;
      unsubscribe?.();
      model?.close();
    };
  }, [api, fetch]);
  if (state.status === 'error') {
    return <div role="alert">Sonar: {state.error?.message}</div>;
  }
  if (state.status === 'ready' && readyModel !== undefined) {
    return (
      <div className="sonar-view">
        <SonarChart
          model={readyModel}
          savedView={savedView}
          saveView={saveView}
          onError={error => {
            readyModel.close();
            setState({ status: 'error', rows: 0, keys: 0, error });
          }}
        />
        {filters !== undefined && <FilterStatus filters={filters} />}
        {dashboard && filterColumns.length > 0 && (
          <DashboardFilters model={readyModel} columns={filterColumns} />
        )}
      </div>
    );
  }
  return (
    <div role="status" data-testid="sonar-model-status">
      Loading Sonar data...
    </div>
  );
}
