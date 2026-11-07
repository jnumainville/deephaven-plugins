import { test, expect } from '@playwright/test';
import type * as Entry from './entry';
import type { PerformanceSnapshot } from '../src/model/PerformanceMonitor';

test('profiles completed frames during ticks and zoom without GPU lifecycle errors', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  const result = await page.evaluate(async () => {
    const { controlled, getSharedDevice } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    const current = controlled({ rows: 1000, groups: 4, profiling: true });
    /** Wait on measured GPU completion rather than the DOM chrome's publication count. */
    const completed = async (count: number): Promise<void> => {
      const deadline = performance.now() + 10000;
      while (current.model.performance.snapshot().completed_frames < count) {
        if (current.state.error !== undefined) {
          throw new Error(current.state.error);
        }
        if (performance.now() > deadline) {
          throw new Error('GPU_COMPLETION_TIMEOUT');
        }
        await new Promise(resolve => {
          setTimeout(resolve, 10);
        });
      }
    };
    await completed(1);
    const firstPaint = current.model.performance.snapshot().first_paint_ms;
    current.model.performance.reset();
    for (let i = 0; i < 6; i += 1) {
      current.model.tick(200, i);
      current.canvas.dispatchEvent(
        new WheelEvent('wheel', {
          bubbles: true,
          cancelable: true,
          clientX: 400,
          clientY: 250,
          deltaY: i % 2 === 0 ? -20 : 20,
        })
      );
      await completed(i + 1);
    }
    let metrics: PerformanceSnapshot | undefined;
    current.host.dispatchEvent(
      new CustomEvent('sonar:benchmark', {
        detail: {
          read: (value: PerformanceSnapshot) => {
            metrics = value;
          },
        },
      })
    );
    const device = await getSharedDevice(navigator.gpu);
    current.model.performance.enabled = false;
    current.model.tick(100);
    await new Promise(resolve => {
      setTimeout(resolve, 100);
    });
    current.controller.close();
    await device.queue.onSubmittedWorkDone();
    return {
      metrics,
      firstPaint,
      timestamps: device.features.has('timestamp-query'),
      error: current.state.error,
    };
  });
  expect(result.error).toBeUndefined();
  expect(result.firstPaint).not.toBeNull();
  expect(result.metrics?.completed_frames).toBeGreaterThanOrEqual(6);
  expect(
    result.metrics?.stages.input_to_completion.count
  ).toBeGreaterThanOrEqual(6);
  if (result.timestamps) {
    expect(result.metrics?.gpu_ms_per_frame).toBeGreaterThanOrEqual(0);
  } else expect(result.metrics?.gpu_ms_per_frame).toBeNull();
});

test('rolling circular GPU geometry matches fresh buffers after repeated wraparound', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { scene, theme } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    window.sonarTest = await scene({ rows: 100, groups: 4, rolling: true });
    for (let i = 0; i < 30; i += 1) {
      window.sonarTest.model.roll(8);
      window.sonarTest.renderer.sync();
      window.sonarTest.renderer.draw(800, 500, 1, theme);
    }
    await window.sonarTest.device.queue.onSubmittedWorkDone();
  });
  const incremental = await page.locator('canvas').first().screenshot();
  await page.evaluate(async () => {
    const { reference } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    await reference(window.sonarTest);
  });
  const fresh = await page.locator('canvas').last().screenshot();
  expect(incremental.equals(fresh)).toBe(true);
  expect(await page.evaluate(() => window.sonarTest.errors)).toEqual([]);
});
