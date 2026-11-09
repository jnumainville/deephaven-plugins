import { ChromeLayout, measureChrome } from '../chart/ChromeLayout';

const rect = (width: number, height: number): DOMRect => ({
  width,
  height,
  x: 0,
  y: 0,
  left: 0,
  top: 0,
  right: width,
  bottom: height,
  toJSON: () => ({ width, height }),
});

it('measures separate intrinsic lanes and coalesces updates without feedback', async () => {
  jest.useFakeTimers();
  let resize: ResizeObserverCallback | undefined;
  const disconnect = jest.fn();
  Object.defineProperty(globalThis, 'ResizeObserver', {
    configurable: true,
    value: class {
      constructor(callback: ResizeObserverCallback) {
        resize = callback;
      }

      observe = jest.fn();

      unobserve = jest.fn();

      disconnect = disconnect;
    },
  });
  const host = document.createElement('div');
  host.innerHTML =
    '<aside class="sonar-legend sonar-legend-right"></aside><div class="sonar-colorbars"></div><svg class="sonar-last-values"><text>100</text></svg>';
  document.body.append(host);
  const [legend, colorbars, text] = [
    '.sonar-legend',
    '.sonar-colorbars',
    'text',
  ].map(selector => {
    const element = host.querySelector(selector);
    if (element === null) throw new Error('Missing fixture chrome');
    return element;
  });
  jest.spyOn(legend, 'getBoundingClientRect').mockReturnValue(rect(252.5, 80));
  jest.spyOn(colorbars, 'getBoundingClientRect').mockReturnValue(rect(75, 100));
  const labelBounds = jest
    .spyOn(text, 'getBoundingClientRect')
    .mockReturnValue(rect(55, 16));
  const publish = jest.fn();
  const layout = new ChromeLayout(host, publish);
  jest.advanceTimersByTime(20);
  expect(publish).toHaveBeenLastCalledWith({
    toolbarHeight: 0,
    legendWidth: 261,
    legendHeight: 88,
    lastWidth: 63,
    colorbarWidth: 83,
  });
  expect(host.style.getPropertyValue('--sn-legend-dock-width')).toBe('261px');
  if (resize === undefined) throw new Error('Missing resize observer');
  const observer: ResizeObserver = {
    observe: jest.fn(),
    unobserve: jest.fn(),
    disconnect,
  };
  resize([], observer);
  resize([], observer);
  jest.advanceTimersByTime(20);
  expect(publish).toHaveBeenCalledTimes(1);
  labelBounds.mockReturnValue(rect(120, 16));
  text.textContent = 'Longer live label';
  await Promise.resolve();
  jest.advanceTimersByTime(20);
  expect(publish).toHaveBeenCalledTimes(2);
  expect(layout.measurements?.lastWidth).toBe(128);
  resize([], observer);
  layout.close();
  jest.advanceTimersByTime(20);
  expect(publish).toHaveBeenCalledTimes(2);
  expect(disconnect).toHaveBeenCalledTimes(1);
  const toolbar = document.createElement('div');
  toolbar.className = 'sonar-toolbar';
  jest.spyOn(toolbar, 'getBoundingClientRect').mockReturnValue(rect(208, 28));
  host.append(toolbar);
  expect(measureChrome(host).toolbarHeight).toBe(36);
  host.replaceChildren();
  expect(measureChrome(host)).toEqual({
    toolbarHeight: 0,
    legendWidth: 0,
    legendHeight: 0,
    lastWidth: 0,
    colorbarWidth: 0,
  });
  host.remove();
  Reflect.deleteProperty(globalThis, 'ResizeObserver');
  jest.useRealTimers();
});
