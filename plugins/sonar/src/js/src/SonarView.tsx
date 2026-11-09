import { useEffect, useState } from 'react';
import { useApi } from '@deephaven/jsapi-bootstrap';
import type { WidgetComponentProps } from '@deephaven/plugin';
import { SonarModel, type ModelState } from './model/SonarModel';
import type { WidgetHandle } from './transport/jsapi/JsApiEvents';
import SonarChart from './chart/SonarChart';
import type { ViewState } from './chart/ViewState';

/** Own one widget/model and mount the chart only after both initial snapshots arrive. */
export default function SonarView({
  fetch,
  savedView,
  saveView,
}: WidgetComponentProps<WidgetHandle> & {
  savedView?: ViewState;
  saveView?: (view: ViewState) => void;
}): JSX.Element {
  const api = useApi();
  const [readyModel, setReadyModel] = useState<SonarModel>();
  const [state, setState] = useState<ModelState>({
    status: 'loading',
    rows: 0,
    keys: 0,
  });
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
      <SonarChart
        model={readyModel}
        savedView={savedView}
        saveView={saveView}
        onError={error => {
          readyModel.close();
          setState({ status: 'error', rows: 0, keys: 0, error });
        }}
      />
    );
  }
  return (
    <div role="status" data-testid="sonar-model-status">
      Loading Sonar data...
    </div>
  );
}
