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
