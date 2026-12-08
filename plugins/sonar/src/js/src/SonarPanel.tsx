import { useCallback, useContext, useState } from 'react';
import type { WidgetPanelProps } from '@deephaven/plugin';
import { DashboardIdContext } from '@deephaven/dashboard';
import { WidgetPanel } from '@deephaven/dashboard-core-plugins';
import type { ViewState } from './chart/ViewState';
import { parseViewState } from './chart/ViewState';
import type { WidgetHandle } from './transport/jsapi/JsApiEvents';
import SonarView from './SonarView';

/** Persist each dashboard panel independently using its existing layout container. */
export default function SonarPanel({
  fetch,
  glContainer,
  glEventHub,
  metadata,
  panelState,
}: WidgetPanelProps<WidgetHandle> & {
  panelState?: unknown;
}): JSX.Element {
  const [initial] = useState(() => {
    if (panelState === undefined) return undefined;
    if (panelState === null || typeof panelState !== 'object') {
      throw new Error('INVALID_VIEW_STATE: malformed saved panel state');
    }
    return parseViewState(
      'sonarView' in panelState ? panelState.sonarView : undefined
    );
  });
  const dashboard = useContext(DashboardIdContext) != null;
  const save = useCallback(
    (view: ViewState) => {
      const state = glContainer.getState() ?? {};
      const previous = state.panelState;
      glContainer.setState({
        ...state,
        panelState: {
          ...(previous !== null && typeof previous === 'object'
            ? previous
            : {}),
          sonarView: view,
        },
      });
    },
    [glContainer]
  );
  return (
    <WidgetPanel
      glContainer={glContainer}
      glEventHub={glEventHub}
      descriptor={{
        ...metadata,
        name: metadata?.name ?? 'Sonar',
        type: metadata?.type ?? 'deephaven.plot.sonar.Figure',
      }}
    >
      <SonarView
        fetch={fetch}
        savedView={initial}
        saveView={save}
        dashboard={dashboard}
      />
    </WidgetPanel>
  );
}
