import { test, expect, type Page } from '@playwright/test';
import type * as Entry from './entry';

declare global {
  interface Window {
    sonarTest: Awaited<ReturnType<typeof Entry.scene>>;
    sonarControlled: ReturnType<typeof Entry.controlled>;
  }
}

/** Count colored GPU pixels from the browser's actual composited canvas output. */
async function pixels(
  page: Page
): Promise<{ red: number; blue: number; total: number; redBands: number[] }> {
  const png = await page.locator('canvas').first().screenshot();
  return page.evaluate(async encoded => {
    const image = new Image();
    image.src = `data:image/png;base64,${encoded}`;
    await image.decode();
    const canvas = document.createElement('canvas');
    canvas.width = image.width;
    canvas.height = image.height;
    const context = canvas.getContext('2d');
    if (context === null) throw new Error('Missing readback context');
    context.drawImage(image, 0, 0);
    const values = context.getImageData(0, 0, canvas.width, canvas.height).data;
    let red = 0;
    let blue = 0;
    const redBands = [0, 0, 0, 0, 0];
    for (let i = 0; i < values.length; i += 4) {
      if (values[i] > 150 && values[i + 1] < 100 && values[i + 2] < 100) {
        red += 1;
        const band = Math.min(
          4,
          Math.floor((((i / 4) % canvas.width) / canvas.width) * 5)
        );
        redBands[band] += 1;
      }
      if (values[i + 2] > 150 && values[i] < 100 && values[i + 1] < 100) {
        blue += 1;
      }
    }
    return { red, blue, total: red + blue, redBands };
  }, png.toString('base64'));
}

test.beforeEach(async ({ page }) => {
  await page.goto('/renderer-tests/');
});

test('reports WEBGPU_UNAVAILABLE rather than showing an empty successful chart', async ({
  page,
}) => {
  await page.evaluate(async () => {
    Object.defineProperty(navigator, 'gpu', {
      value: undefined,
      configurable: true,
    });
    const { controlled } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    window.sonarControlled = controlled();
  });
  await expect(page.locator('#chart')).toHaveAttribute(
    'data-error',
    /WEBGPU_UNAVAILABLE/
  );
  expect(await page.locator('#chart').getAttribute('data-ready')).toBeNull();
});

test('draws grouped lines, modifies pixels on ticks, and submits no GPU validation errors', async ({
  page,
}) => {
  await page.evaluate(async () => {
    const { scene } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    window.sonarTest = await scene();
  });
  const initial = await pixels(page);
  expect(initial.red).toBeGreaterThan(300);
  expect(initial.blue).toBeGreaterThan(300);
  await page.evaluate(async () => {
    const current = window.sonarTest;
    current.model.tick(150, 2);
    current.renderer.sync();
    const { theme } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    current.renderer.draw(800, 500, 1, theme);
    await current.device.queue.onSubmittedWorkDone();
  });
  const changed = await pixels(page);
  expect(changed.total).toBeGreaterThan(600);
  expect(changed).not.toEqual(initial);
  expect(await page.evaluate(() => window.sonarTest.errors)).toEqual([]);
});

test('distinguishes adjacent epoch nanoseconds and large-offset fractional doubles', async ({
  page,
}) => {
  for (const options of [
    { rows: 5, groups: 1, point: true, origin: '1794000000000000000' },
    { rows: 5, groups: 1, point: true, doubleOrigin: 1000000000000 },
    { rows: 5, groups: 1, point: true, origin: '-9223372036854775807' },
    { rows: 5, groups: 1, point: true, origin: '-3' },
  ]) {
    await page.evaluate(async value => {
      window.sonarTest?.renderer.dispose();
      document.querySelector('canvas')?.remove();
      const { scene } = (await import(
        '/renderer-tests/entry.ts' as string
      )) as typeof Entry;
      window.sonarTest = await scene(value);
    }, options);
    const count = await pixels(page);
    expect(count.red).toBeGreaterThan(80);
    for (const band of count.redBands) expect(band).toBeGreaterThan(8);
    expect(await page.evaluate(() => window.sonarTest.errors)).toEqual([]);
  }
});

test('wheel zoom, drag pan, reset, CSS invalidation and shared-device recovery work', async ({
  page,
}) => {
  await page.evaluate(async () => {
    const { controlled } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    window.sonarControlled = controlled();
  });
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  await page.locator('#chart').evaluate(element => {
    element.style.setProperty('width', '700px');
  });
  await expect
    .poll(() => page.evaluate(() => document.querySelector('canvas')?.width))
    .toBe(700);
  const initial = await page.evaluate(
    () => window.sonarControlled.state.chrome?.axes[0].scale
  );
  await page.locator('canvas').dispatchEvent('wheel', {
    clientX: 400,
    clientY: 240,
    deltaY: -500,
    deltaMode: 0,
  });
  await expect
    .poll(() =>
      page.evaluate(
        () => window.sonarControlled.state.chrome?.axes[0].scale.max
      )
    )
    .not.toBe(initial?.max);
  const zoomed = await page.evaluate(() =>
    String(window.sonarControlled.state.chrome?.axes[0].scale.origin)
  );
  await page.mouse.move(400, 240);
  await page.mouse.down();
  await page.mouse.move(450, 240);
  await page.mouse.up();
  await expect
    .poll(() =>
      page.evaluate(() =>
        String(window.sonarControlled.state.chrome?.axes[0].scale.origin)
      )
    )
    .not.toBe(zoomed);
  await page
    .locator('canvas')
    .dispatchEvent('dblclick', { clientX: 400, clientY: 240 });
  await expect
    .poll(() =>
      page.evaluate(
        () => window.sonarControlled.state.chrome?.axes[0].scale.max
      )
    )
    .toBe(initial?.max);
  await page
    .locator('#chart')
    .evaluate(element =>
      element.style.setProperty('--sn-grid-color', '#00ff00')
    );
  await expect
    .poll(() =>
      page.evaluate(() => window.sonarControlled.state.chrome?.theme.grid)
    )
    .toBe('#00ff00');
  const beforeRecovery = await page.evaluate(async () => {
    const { getSharedDevice } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    const device = await getSharedDevice(navigator.gpu);
    const { frames } = window.sonarControlled.state;
    device.destroy();
    return frames;
  });
  await expect
    .poll(() => page.evaluate(() => window.sonarControlled.state.frames))
    .toBeGreaterThan(beforeRecovery);
  const recovered = await pixels(page);
  expect(recovered.total).toBeGreaterThan(600);
  const recoveredImage = await page.locator('canvas').screenshot();
  await page.evaluate(() => window.sonarControlled.model.tick(20, 3));
  await expect
    .poll(async () =>
      (await page.locator('canvas').screenshot()).equals(recoveredImage)
    )
    .toBe(false);
  expect((await pixels(page)).total).toBeGreaterThan(600);
  expect(
    await page.evaluate(() => window.sonarControlled.state.error)
  ).toBeUndefined();
  await page.evaluate(async () => {
    const { getSharedDevice } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    (await getSharedDevice(navigator.gpu)).destroy();
  });
  await expect(page.locator('#chart')).toHaveAttribute(
    'data-error',
    /DEVICE_LOST/
  );
});
