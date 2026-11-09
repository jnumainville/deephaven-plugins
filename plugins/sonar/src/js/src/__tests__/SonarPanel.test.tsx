import { fireEvent, render, screen } from '@testing-library/react';
import { TestUtils } from '@deephaven/test-utils';
import { dehydrate, hydrate } from '@deephaven/dashboard';
import type { EventEmitter, ItemContainer } from '@deephaven/golden-layout';
import SonarPanel from '../SonarPanel';
import type { ViewState } from '../chart/ViewState';

jest.mock('@deephaven/dashboard-core-plugins', () => ({
  WidgetPanel: ({ children }: { children: React.ReactNode }) => (
    <div>{children}</div>
  ),
}));

jest.mock('../SonarView', () => ({
  __esModule: true,
  default: ({
    savedView,
    saveView,
  }: {
    savedView?: ViewState;
    saveView: (view: ViewState) => void;
  }) => (
    <button
      type="button"
      onClick={() =>
        saveView({
          axes: { x: { origin: '9223372036854775807', min: -10, max: 10 } },
          hidden: ['0/0/7'],
          mode: 'zoom',
        })
      }
    >
      {JSON.stringify(savedView ?? {})}
    </button>
  ),
}));

it('preserves host state and restores exact per-panel ranges after a dashboard remount', () => {
  let state: Record<string, unknown> = {
    metadata: { name: 'plot' },
    unrelated: 5,
  };
  const glContainer = TestUtils.createMockProxy<ItemContainer>({
    getState: () => state,
    setState: next => {
      state = next;
    },
  });
  const props = {
    fetch: jest.fn(),
    glContainer,
    glEventHub: TestUtils.createMockProxy<EventEmitter>(),
    localDashboardId: 'dashboard',
  };
  const panel = (
    <SonarPanel
      fetch={props.fetch}
      glContainer={props.glContainer}
      glEventHub={props.glEventHub}
      localDashboardId={props.localDashboardId}
    />
  );
  const first = render(panel);
  fireEvent.click(screen.getByRole('button'));
  expect(state.metadata).toEqual({ name: 'plot' });
  expect(state.unrelated).toBe(5);
  first.unmount();
  const config = dehydrate(
    TestUtils.createMockProxy<Parameters<typeof dehydrate>[0]>({
      props: { metadata: { name: 'plot' } },
      componentState: state,
    })
  );
  const saved = hydrate(JSON.parse(JSON.stringify(config.props)), 'dashboard');
  expect(saved.panelState).toEqual(state.panelState);
  render(
    <SonarPanel
      fetch={props.fetch}
      glContainer={props.glContainer}
      glEventHub={props.glEventHub}
      localDashboardId={props.localDashboardId}
      panelState={saved.panelState}
    />
  );
  expect(screen.getByRole('button')).toHaveTextContent('9223372036854775807');
  expect(screen.getByRole('button')).toHaveTextContent('"mode":"zoom"');
  expect(screen.getByRole('button')).toHaveTextContent('0/0/7');
});
