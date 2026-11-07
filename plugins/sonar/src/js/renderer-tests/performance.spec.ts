import { test, expect } from '@playwright/test';
import type * as Entry from './entry';

test('measures the PR 3 raw line workload, including ticking apply and upload', async ({
  page,
}) => {
  test.skip(
    process.env.SONAR_PERFORMANCE !== '1',
    'Opt-in large-data hardware measurement'
  );
  test.setTimeout(180000);
  const rows = Number(process.env.SONAR_ROWS ?? 10000000);
  expect(Number.isSafeInteger(rows) && rows > 0).toBe(true);
  await page.goto('/renderer-tests/');
  const result = await page.evaluate(async count => {
    const adapter = await navigator.gpu.requestAdapter({
      powerPreference: 'high-performance',
    });
    if (adapter === null) throw new Error('WEBGPU_UNAVAILABLE');
    const { info } = adapter;
    if (
      /swiftshader|llvmpipe|software/i.test(
        `${info.vendor} ${info.architecture} ${info.description}`
      )
    ) {
      throw new Error(
        'HARDWARE_GPU_REQUIRED: native GPU performance cannot be measured on a software adapter'
      );
    }
    const { scene, theme } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    const started = performance.now();
    const current = await scene({ rows: count, groups: 200 });
    const firstPaintMs = performance.now() - started;
    const begin = performance.now();
    let frames = 0;
    let modified = 0;
    let cpuMs = 0;
    let longestFrameMs = 0;
    /** Measure submitted/completed frames, not an unconstrained command-queue backlog. */
    const step = async (): Promise<void> => {
      await new Promise<void>(resolve => {
        requestAnimationFrame(() => resolve());
      });
      const start = performance.now();
      const required = Math.floor((start - begin) * 10);
      if (required - modified >= 1000) {
        const batch = Math.min(count, required - modified);
        current.model.tick(batch, frames / 10);
        current.renderer.sync();
        modified += batch;
      }
      current.renderer.draw(800, 500, 1, theme);
      cpuMs += performance.now() - start;
      await current.device.queue.onSubmittedWorkDone();
      longestFrameMs = Math.max(longestFrameMs, performance.now() - start);
      frames += 1;
    };
    while (performance.now() - begin < 5000) await step();
    const elapsed = performance.now() - begin;
    current.renderer.dispose();
    return {
      rows: count,
      groups: 200,
      adapter: {
        vendor: info.vendor,
        architecture: info.architecture,
        description: info.description,
      },
      firstPaintMs,
      fps: (frames / elapsed) * 1000,
      cpuMsPerFrame: cpuMs / frames,
      completedModifiedRowsPerSecond: (modified / elapsed) * 1000,
      longestFrameMs,
      errors: current.errors,
    };
  }, rows);
  process.stdout.write(`SONAR_PR3_MEASUREMENT ${JSON.stringify(result)}\n`);
  expect(result.errors).toEqual([]);
  expect(result.fps).toBeGreaterThanOrEqual(60);
  expect(result.completedModifiedRowsPerSecond).toBeGreaterThanOrEqual(9800);
});
