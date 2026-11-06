import { useEffect, useState } from 'react';
import { useApi } from '@deephaven/jsapi-bootstrap';
import type { WidgetComponentProps } from '@deephaven/plugin';
import { SonarModel, type ModelState } from './model/SonarModel';
import type { WidgetHandle } from './transport/jsapi/JsApiEvents';

/** Show honest model readiness until the WebGPU renderer lands in PR 3. */
export default function SonarView({
  fetch,
}: WidgetComponentProps<WidgetHandle>): JSX.Element {
  const api = useApi();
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
    /** Own the asynchronous widget fetch, including unmounts and initialization errors. */
    async function connect(): Promise<void> {
      try {
        const widget = await fetch();
        if (cancelled) {
          widget.close();
          return;
        }
        model = new SonarModel(api, widget);
        unsubscribe = model.subscribe(setState);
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
  return (
    <div role="status" data-testid="sonar-model-status">
      {state.status === 'ready'
        ? `Sonar data ready (${state.rows} marks). Renderer not yet available.`
        : 'Loading Sonar data...'}
    </div>
  );
}
