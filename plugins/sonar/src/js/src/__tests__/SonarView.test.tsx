import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
} from '@testing-library/react';
import SonarView from '../SonarView';
import {
  api as mockApi,
  Events,
  marks,
  keys,
  mockTable,
  spec,
  tableData,
} from './fixtures';
import type { WidgetHandle } from '../transport/jsapi/JsApiEvents';

jest.mock('@deephaven/jsapi-bootstrap', () => ({
  useApi: () => mockApi,
}));

jest.mock('../chart/SonarChart', () => ({
  __esModule: true,
  default: ({ onError }: { onError: (error: Error) => void }) => (
    <button
      type="button"
      data-testid="connected-chart"
      onClick={() => onError(new Error('WEBGPU_UNAVAILABLE'))}
    >
      Chart
    </button>
  ),
}));

it('mounts the renderer after both snapshots and cleans up the model on unmount', async () => {
  const mark = mockTable();
  const key = mockTable(keys([]));
  const events = new Events();
  const widget: WidgetHandle = {
    close: jest.fn(),
    getDataAsString: () =>
      JSON.stringify({
        type: 'FIGURE',
        spec: spec(),
        tables: { marks: 0, keys: 1 },
      }),
    exportedObjects: [mark.table, key.table].map(table => ({
      type: 'Table',
      fetch: async () => table,
      reexport: jest.fn(),
      close: jest.fn(),
    })),
    addEventListener: events.addEventListener.bind(events),
  };
  const { unmount } = render(<SonarView fetch={jest.fn(async () => widget)} />);
  await waitFor(() => expect(mark.table.subscribe).toHaveBeenCalledTimes(1));
  act(() => {
    mark.events.emit('updated', tableData(marks([{ id: BigInt(1) }])));
    key.events.emit('updated', tableData(keys([{ id: BigInt(7) }])));
  });
  expect(screen.getByTestId('connected-chart')).toBeInTheDocument();
  fireEvent.click(screen.getByTestId('connected-chart'));
  expect(screen.getByRole('alert')).toHaveTextContent('WEBGPU_UNAVAILABLE');
  expect(widget.close).toHaveBeenCalledTimes(1);
  unmount();
  expect(widget.close).toHaveBeenCalledTimes(1);
  expect(mark.subscription.close).toHaveBeenCalledTimes(1);
  expect(key.subscription.close).toHaveBeenCalledTimes(1);
});

it('surfaces widget fetch failures instead of displaying success', async () => {
  render(
    <SonarView
      fetch={async () => {
        throw new Error('fetch unavailable');
      }}
    />
  );
  expect(await screen.findByRole('alert')).toHaveTextContent(
    'fetch unavailable'
  );
});
