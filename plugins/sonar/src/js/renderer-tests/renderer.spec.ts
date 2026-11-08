import { test, expect, type Page } from '@playwright/test';
import { readFileSync } from 'node:fs';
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

test('corrected live styles recover after an invalid color without replacing controller or losing zoom', async ({
  page,
}) => {
  await page.evaluate(async () => {
    const { controlled } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    window.sonarControlled = controlled({ styled: true, rows: 100, groups: 2 });
  });
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  const initial = await page.evaluate(
    () =>
      window.sonarControlled.state.chrome?.axes.map(axis => [
        axis.scale.min,
        axis.scale.max,
      ])
  );
  await page.locator('canvas').hover();
  await page.mouse.wheel(0, -180);
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.sonarControlled.state.chrome?.axes.map(axis => [
            axis.scale.min,
            axis.scale.max,
          ])
      )
    )
    .not.toEqual(initial);
  const range = await page.evaluate(
    () =>
      window.sonarControlled.state.chrome?.axes.map(axis => [
        axis.scale.min,
        axis.scale.max,
      ])
  );
  await page.evaluate(() => window.sonarControlled.model.style('leminchiffon'));
  await expect(page.locator('#chart')).toHaveAttribute(
    'data-error',
    /invalid color leminchiffon/
  );
  await page.evaluate(() => window.sonarControlled.model.style('blue'));
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
  expect((await pixels(page)).blue).toBeGreaterThan(50);
  expect(
    await page.evaluate(
      () =>
        window.sonarControlled.state.chrome?.axes.map(axis => [
          axis.scale.min,
          axis.scale.max,
        ])
    )
  ).toEqual(range);
  await page.evaluate(() => window.sonarControlled.model.style('leminchiffon'));
  await expect(page.locator('#chart')).toHaveAttribute(
    'data-error',
    /invalid color/
  );
  await page.evaluate(() => window.sonarControlled.model.style('red'));
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
  expect((await pixels(page)).red).toBeGreaterThan(50);
  await page.evaluate(() => window.sonarControlled.controller.close());
});

test('an invalid initial theme recovers when its CSS value is corrected', async ({
  page,
}) => {
  await page.evaluate(async () => {
    const host = document.getElementById('chart');
    if (host === null) throw new Error('Missing chart');
    host.style.setProperty('--sn-color-0', 'leminchiffon');
    const { controlled } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    window.sonarControlled = controlled({ rows: 100, groups: 1 });
  });
  await expect(page.locator('#chart')).toHaveAttribute(
    'data-error',
    /invalid color leminchiffon/
  );
  await page.evaluate(() =>
    window.sonarControlled.host.style.setProperty('--sn-color-0', 'red')
  );
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
  expect((await pixels(page)).red).toBeGreaterThan(50);
  await page.evaluate(() => window.sonarControlled.controller.close());
});

test('inherits the actual Deephaven dark/light colorways and preserves Sonar overrides', async ({
  page,
}) => {
  for (const mode of ['dark', 'light']) {
    const css = ['palette', 'semantic', 'semantic-chart']
      .map(part =>
        readFileSync(
          new URL(
            `../../../../../node_modules/@deephaven/components/dist/theme/theme-${mode}/theme-${mode}-${part}.css`,
            import.meta.url
          ),
          'utf8'
        )
      )
      .join('\n');
    await page.addStyleTag({ content: css });
    const palette = await page.evaluate(async () => {
      const { resolveTheme } = (await import(
        '/renderer-tests/entry.ts' as string
      )) as typeof Entry;
      const host = document.getElementById('chart');
      if (host === null) throw new Error('Missing chart host');
      return resolveTheme(host).palette;
    });
    expect(palette).toHaveLength(11);
    const first = mode === 'dark' ? [116, 214, 225] : [0, 74, 115];
    const second = mode === 'dark' ? [155, 217, 108] : [0, 122, 77];
    expect(palette[0]).toEqual([...first.map(value => value / 255), 1]);
    expect(palette[1]).toEqual([...second.map(value => value / 255), 1]);
    const override = await page.evaluate(async () => {
      const { resolveTheme } = (await import(
        '/renderer-tests/entry.ts' as string
      )) as typeof Entry;
      const host = document.getElementById('chart');
      if (host === null) throw new Error('Missing chart host');
      host.style.setProperty('--sn-color-0', '#ff0000');
      const theme = resolveTheme(host);
      host.style.removeProperty('--sn-color-0');
      return theme.palette;
    });
    expect(override[0]).toEqual([1, 0, 0, 1]);
    expect(override.slice(1)).toEqual(palette.slice(1));
  }
});

test('recolors live GPU marks when the inherited colorway changes', async ({
  page,
}) => {
  await page.evaluate(async () => {
    document.documentElement.style.setProperty(
      '--dh-color-chart-colorway',
      'rgb(255, 0, 0) color(srgb 0 0 1)'
    );
    const { controlled } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    window.sonarControlled = controlled();
  });
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  await expect.poll(async () => (await pixels(page)).red).toBeGreaterThan(300);
  expect((await pixels(page)).blue).toBeGreaterThan(300);
  await page.evaluate(() =>
    document.documentElement.style.setProperty(
      '--dh-color-chart-colorway',
      'color-mix(in srgb, rgb(0, 255, 0) 100%, black) rgb(0, 0, 255)'
    )
  );
  await expect.poll(async () => (await pixels(page)).red).toBe(0);
  expect((await pixels(page)).blue).toBeGreaterThan(300);
  expect(
    await page.evaluate(
      () => window.sonarControlled.state.chrome?.theme.palette[0]
    )
  ).toEqual([0, 1, 0, 1]);
  expect(
    await page.evaluate(() => window.sonarControlled.state.error)
  ).toBeUndefined();
  await page.evaluate(() => window.sonarControlled.controller.close());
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
