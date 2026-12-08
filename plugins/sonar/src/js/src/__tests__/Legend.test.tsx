import { useState } from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import Legend from '../chart/Legend';
import { legendLines } from '../chart/useLegendSizing';

/** Hold legend search text the way the chart's interaction state does. */
function SearchableLegend(
  props: Omit<Parameters<typeof Legend>[0], 'search' | 'setSearch'>
): JSX.Element {
  const [search, setSearch] = useState('');
  // eslint-disable-next-line react/jsx-props-no-spreading
  return <Legend {...props} search={search} setSearch={setSearch} />;
}

it('wraps long labels at words and truncates only after two measured lines', () => {
  const measure = (text: string): number => text.length * 8;
  expect(legendLines('Price', 64, measure)).toEqual(['Price']);
  expect(legendLines('Portfolio return', 80, measure)).toEqual([
    'Portfolio',
    'return',
  ]);
  expect(legendLines('A strategy with many more words', 80, measure)).toEqual([
    'A strategy',
    'with many\u2026',
  ]);
});

beforeAll(() => {
  jest.spyOn(HTMLCanvasElement.prototype, 'getContext').mockImplementation(
    () =>
      ({
        font: '12px sans-serif',
        measureText: (text: string) => ({ width: text.length * 8 }),
      }) as CanvasRenderingContext2D
  );
  Object.defineProperty(globalThis, 'ResizeObserver', {
    configurable: true,
    value: class {
      observe = jest.fn();

      disconnect = jest.fn();
    },
  });
});
afterAll(() => {
  jest.restoreAllMocks();
  Reflect.deleteProperty(globalThis, 'ResizeObserver');
});

it('virtualizes 500 groups, searches and separates toggle/isolate/keyboard activation', () => {
  const activate = jest.fn();
  const items = Array.from({ length: 500 }, (_, i) => ({
    id: `0/0/${i}`,
    layer: 0,
    group: { Sym: `Group ${i}` },
    label:
      i === 499
        ? 'Group 499 with a name longer than the visible window'
        : `Group ${i}`,
    color: 'red',
    hidden: false,
    stats: { last: '3' },
  }));
  const { unmount } = render(
    <SearchableLegend
      items={items}
      position="right"
      activate={activate}
      highlight={jest.fn()}
    />
  );
  const { width } = screen.getByTestId('sonar-legend').style;
  expect(width).not.toBe('');
  expect(screen.getAllByTestId('sonar-legend-item').length).toBeLessThanOrEqual(
    12
  );
  fireEvent.change(screen.getByLabelText('Search legend'), {
    target: { value: 'Group 499' },
  });
  const button = screen.getByTestId('sonar-legend-item');
  expect(screen.getByTestId('sonar-legend').style.width).toBe(width);
  fireEvent.click(button, { detail: 0 });
  expect(activate).toHaveBeenLastCalledWith('0/0/499', false);
  fireEvent.doubleClick(button);
  expect(activate).toHaveBeenLastCalledWith('0/0/499', true);
  unmount();
});

it('does not lose quick clicks on different traces', () => {
  jest.useFakeTimers();
  const activate = jest.fn();
  const items = ['A', 'B'].map(label => ({
    id: label,
    layer: 0,
    label,
    group: {},
    color: 'red',
    hidden: false,
    stats: {},
  }));
  const { unmount } = render(
    <SearchableLegend
      items={items}
      position="right"
      activate={activate}
      highlight={jest.fn()}
    />
  );
  const buttons = screen.getAllByTestId('sonar-legend-item');
  fireEvent.click(buttons[0], { detail: 1 });
  fireEvent.click(buttons[1], { detail: 1 });
  jest.advanceTimersByTime(220);
  expect(activate.mock.calls).toEqual([
    ['A', false],
    ['B', false],
  ]);
  unmount();
  jest.useRealTimers();
});

it('allows explicit search opt-in/out and clears filters when disabled', () => {
  const items = Array.from({ length: 12 }, (_, i) => ({
    id: `${i}`,
    layer: 0,
    label: `Group ${i}`,
    group: {},
    color: 'red',
    hidden: false,
    stats: {},
  }));
  const props = {
    position: 'right',
    activate: jest.fn(),
    highlight: jest.fn(),
  };
  const legend = (count: number, searchEnabled?: boolean): JSX.Element => (
    <SearchableLegend
      position={props.position}
      activate={props.activate}
      highlight={props.highlight}
      items={items.slice(0, count)}
      searchEnabled={searchEnabled}
    />
  );
  const { rerender } = render(legend(2));
  expect(screen.queryByLabelText('Search legend')).toBeNull();
  rerender(legend(2, true));
  fireEvent.change(screen.getByLabelText('Search legend'), {
    target: { value: 'Group 1' },
  });
  expect(screen.getAllByTestId('sonar-legend-item')).toHaveLength(1);
  rerender(legend(12, false));
  expect(screen.queryByLabelText('Search legend')).toBeNull();
  expect(screen.getAllByTestId('sonar-legend-item')).toHaveLength(12);
  rerender(legend(12, true));
  expect(screen.getByLabelText('Search legend')).toHaveValue('');
  expect(screen.getAllByTestId('sonar-legend-item')).toHaveLength(12);
});

it('shares docked headers across sparse statistics without changing horizontal captions', () => {
  const items = ['A', 'B'].map((label, i) => ({
    id: label,
    layer: 0,
    label,
    group: {},
    color: 'red',
    hidden: false,
    stats: Object.fromEntries([i === 0 ? ['last', '12'] : ['count', '4']]),
  }));
  const legend = (position: string): JSX.Element => (
    <SearchableLegend
      items={items}
      position={position}
      activate={jest.fn()}
      highlight={jest.fn()}
    />
  );
  const { rerender } = render(legend('right'));
  const header = screen.getByTestId('sonar-legend-header');
  expect(header.textContent).toBe('lastcount');
  const rows = screen.getAllByTestId('sonar-legend-item');
  expect(rows[0].querySelector('.sonar-legend-stat-name')).toBeNull();
  expect(rows[1].querySelector('[aria-label="last: "]')).not.toBeNull();
  expect(rows[1].querySelector('[aria-label="count: 4"]')).not.toBeNull();
  rerender(legend('left'));
  expect(screen.getByTestId('sonar-legend-header')).toBeVisible();
  for (const position of ['top', 'bottom']) {
    rerender(legend(position));
    expect(screen.queryByTestId('sonar-legend-header')).toBeNull();
    expect(
      screen
        .getAllByTestId('sonar-legend-item')[0]
        .querySelector('.sonar-legend-stat-name')
    ).toHaveTextContent('last');
  }
});
