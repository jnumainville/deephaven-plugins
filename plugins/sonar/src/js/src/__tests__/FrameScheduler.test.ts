/** @jest-environment jsdom */
import { FrameScheduler } from '../chart/FrameScheduler';

it('coalesces 100 input invalidations into one GPU frame and retains the newest pending view', async () => {
  const callbacks: FrameRequestCallback[] = [];
  jest.spyOn(window, 'requestAnimationFrame').mockImplementation(callback => {
    callbacks.push(callback);
    return callbacks.length;
  });
  jest.spyOn(window, 'cancelAnimationFrame').mockImplementation(() => {
    // Scheduled callbacks are driven explicitly by this test.
  });
  let release: (() => void) | undefined;
  const work = new Promise<void>(resolve => {
    release = resolve;
  });
  const completed = jest.fn();
  const failed = jest.fn();
  const draw = jest.fn((): void =>
    scheduler.submitted(work, completed, failed)
  );
  const scheduler = new FrameScheduler(draw);
  for (let i = 0; i < 100; i += 1) scheduler.invalidate();
  expect(callbacks).toHaveLength(1);
  callbacks.shift()?.(0);
  for (let i = 0; i < 100; i += 1) scheduler.invalidate();
  expect(callbacks).toHaveLength(0);
  expect(draw).toHaveBeenCalledTimes(1);
  release?.();
  await Promise.resolve();
  expect(callbacks).toHaveLength(1);
  expect(completed).toHaveBeenCalledTimes(1);
  scheduler.close();
  jest.restoreAllMocks();
});

it('defers invalidations raised during draw until the GPU frame completes', async () => {
  const callbacks: FrameRequestCallback[] = [];
  jest.spyOn(window, 'requestAnimationFrame').mockImplementation(callback => {
    callbacks.push(callback);
    return callbacks.length;
  });
  let release: (() => void) | undefined;
  const work = new Promise<void>(resolve => {
    release = resolve;
  });
  const draw = jest.fn((): void => {
    scheduler.invalidate();
    scheduler.submitted(work, jest.fn(), jest.fn());
  });
  const scheduler = new FrameScheduler(draw);
  scheduler.invalidate();
  callbacks.shift()?.(0);
  expect(callbacks).toHaveLength(0);
  release?.();
  await Promise.resolve();
  expect(callbacks).toHaveLength(1);
  scheduler.close();
  jest.restoreAllMocks();
});

it('ignores completion and failures from an old device after recovery or close', async () => {
  const scheduler = new FrameScheduler(jest.fn());
  const completed = jest.fn();
  const failed = jest.fn();
  let reject: ((reason: Error) => void) | undefined;
  const work = new Promise<void>((_resolve, fail) => {
    reject = fail;
  });
  scheduler.submitted(work, completed, failed);
  scheduler.reset();
  reject?.(new Error('old device'));
  await Promise.resolve();
  expect(failed).not.toHaveBeenCalled();
  scheduler.submitted(Promise.resolve(), completed, failed);
  scheduler.close();
  await Promise.resolve();
  expect(completed).not.toHaveBeenCalled();
});

it('caps scheduled frames, coalesces pending invalidations and cancels delayed work on close', () => {
  jest.useFakeTimers();
  let now = 0;
  jest.spyOn(performance, 'now').mockImplementation(() => now);
  const callbacks: FrameRequestCallback[] = [];
  jest.spyOn(window, 'requestAnimationFrame').mockImplementation(callback => {
    callbacks.push(callback);
    return callbacks.length;
  });
  jest
    .spyOn(window, 'cancelAnimationFrame')
    .mockImplementation(() => undefined);
  const draw = jest.fn();
  const scheduler = new FrameScheduler(draw, 100);
  scheduler.invalidate();
  callbacks.shift()?.(0);
  now = 20;
  for (let i = 0; i < 10; i += 1) scheduler.invalidate();
  expect(callbacks).toHaveLength(0);
  now = 100;
  jest.advanceTimersByTime(80);
  callbacks.shift()?.(100);
  expect(draw).toHaveBeenCalledTimes(2);
  now = 110;
  scheduler.invalidate();
  scheduler.close();
  jest.runOnlyPendingTimers();
  expect(callbacks).toHaveLength(0);
  jest.restoreAllMocks();
  jest.useRealTimers();
});
