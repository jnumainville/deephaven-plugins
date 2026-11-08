import { createRef } from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import BenchmarkHud from '../chart/BenchmarkHud';
import { PerformanceMonitor } from '../model/PerformanceMonitor';

it('hides the button by default and only profiles while an enabled HUD is open', () => {
  jest.useFakeTimers();
  const monitor = new PerformanceMonitor();
  const container = createRef<HTMLDivElement>();
  const { rerender, unmount } = render(
    <BenchmarkHud container={container} monitor={monitor} />
  );
  expect(screen.queryByRole('button', { name: 'Performance' })).toBeNull();
  expect(monitor.enabled).toBe(false);
  rerender(<BenchmarkHud container={container} monitor={monitor} enabled />);
  expect(monitor.enabled).toBe(false);
  fireEvent.click(screen.getByRole('button', { name: 'Performance' }));
  expect(screen.getByLabelText('Sonar performance')).toBeVisible();
  expect(monitor.enabled).toBe(true);
  rerender(
    <BenchmarkHud container={container} monitor={monitor} enabled={false} />
  );
  expect(screen.queryByRole('button', { name: 'Performance' })).toBeNull();
  expect(monitor.enabled).toBe(false);
  expect(jest.getTimerCount()).toBe(0);
  unmount();
  jest.useRealTimers();
});
