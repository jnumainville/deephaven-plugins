import { expect, test, type Page } from '@playwright/test';
import type { styleScene } from './styleScene';

declare global {
  interface Window {
    sonarStyle: Awaited<ReturnType<typeof styleScene>>;
  }
}

/** Sample composited GPU pixels at a data position and optional pixel offsets. */
async function pixel(page: Page, x: number, dx = 0, dy = 0): Promise<number[]> {
  const png = await page.locator('canvas').screenshot();
  return page.evaluate(
    async ({ encoded, value, offsetX, offsetY }) => {
      const image = new Image();
      image.src = `data:image/png;base64,${encoded}`;
      await image.decode();
      const canvas = document.createElement('canvas');
      canvas.width = image.width;
      canvas.height = image.height;
      const context = canvas.getContext('2d');
      if (context === null) throw new Error('Missing readback context');
      context.drawImage(image, 0, 0);
      const [pixelX, pixelY] = window.sonarStyle.point(value, 2);
      return [
        ...context.getImageData(
          Math.round(pixelX + offsetX),
          Math.round(pixelY + offsetY),
          1,
          1
        ).data,
      ];
    },
    { encoded: png.toString('base64'), value: x, offsetX: dx, offsetY: dy }
  );
}

test('renders numeric color/size/opacity, a matching colorbar, ticks and live group overrides', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { styleScene: create } = (await import(
      '/renderer-tests/styleScene.ts' as string
    )) as { styleScene: typeof styleScene };
    window.sonarStyle = await create({
      numeric: true,
      color_scale: ['red', 'blue'],
      size_map: 'identity',
      opacity_map: 'identity',
    });
  });
  await expect(page.getByTestId('sonar-colorbar-0')).toBeVisible();
  await expect(page.locator('.custom-colorbar')).toHaveCount(1);
  expect(await pixel(page, 1)).toEqual([255, 0, 0, 255]);
  expect(await pixel(page, 3)).toEqual([0, 0, 255, 255]);
  const middle = await pixel(page, 2);
  expect(middle[0]).toBeGreaterThan(180);
  expect(middle[1]).toBeGreaterThan(120);
  expect(middle[2]).toBeGreaterThan(180);
  expect(await pixel(page, 1, 7)).toEqual([255, 255, 255, 255]);
  expect(await pixel(page, 3, 7)).toEqual([0, 0, 255, 255]);
  await page.evaluate(() => window.sonarStyle.tick());
  expect(await pixel(page, 1)).toEqual([0, 0, 255, 255]);
  await page.evaluate(() => window.sonarStyle.recolor());
  expect(await pixel(page, 1)).toEqual([0, 128, 0, 255]);
  expect(await page.evaluate(() => window.sonarStyle.errors)).toEqual([]);
  await page.evaluate(() => window.sonarStyle.renderer.dispose());
});

for (const symbol of [
  'circle',
  'square',
  'diamond',
  'triangle',
  'cross',
  'x',
  'M0 0H10V10H0Z',
]) {
  test(`draws group symbol ${symbol} using real GPU pixels`, async ({
    page,
  }) => {
    await page.goto('/renderer-tests/');
    await page.evaluate(async shape => {
      const { styleScene: create } = (await import(
        '/renderer-tests/styleScene.ts' as string
      )) as { styleScene: typeof styleScene };
      window.sonarStyle = await create({ symbol: shape, color: 'blue' });
    }, symbol);
    expect(await pixel(page, 2)).toEqual([0, 0, 255, 255]);
    const diagonal = ['square', 'x', 'M0 0H10V10H0Z'].includes(symbol);
    expect(await pixel(page, 2, 9, 9)).toEqual(
      diagonal ? [0, 0, 255, 255] : [255, 255, 255, 255]
    );
    if (symbol === 'x') {
      expect(await pixel(page, 2, 9, 0)).toEqual([255, 255, 255, 255]);
    }
    expect(await page.evaluate(() => window.sonarStyle.errors)).toEqual([]);
    await expect(page.getByTestId('sonar-colorbar-0')).toHaveCount(0);
    await page.evaluate(() => window.sonarStyle.renderer.dispose());
  });
}

test('renders group width and dash gaps without per-row stroke buffers', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { styleScene: create } = (await import(
      '/renderer-tests/styleScene.ts' as string
    )) as { styleScene: typeof styleScene };
    window.sonarStyle = await create({
      mark: 'line',
      line_width: 8,
      line_dash: 'dash',
      color: 'blue',
    });
  });
  const samples = await Promise.all(
    Array.from({ length: 20 }, (_, i) => pixel(page, 1.5, i, 0))
  );
  expect(samples.some(c => c[0] === 255 && c[1] === 255)).toBe(true);
  expect(samples.some(c => c[0] === 0 && c[2] === 255)).toBe(true);
  expect(await page.evaluate(() => window.sonarStyle.errors)).toEqual([]);
  await page.evaluate(() => window.sonarStyle.renderer.dispose());
});

test('resolves inherited CSS colors and refreshes ramps when only a custom variable changes', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const host = document.getElementById('chart');
    if (host === null) throw new Error('Missing host');
    host.style.setProperty('--my-mark-color', 'red');
    const { styleScene: create } = (await import(
      '/renderer-tests/styleScene.ts' as string
    )) as { styleScene: typeof styleScene };
    window.sonarStyle = await create({
      numeric: true,
      color_scale: ['var(--my-mark-color)', 'blue'],
      size_map: 'identity',
      opacity_map: 'identity',
    });
  });
  expect(await pixel(page, 1)).toEqual([255, 0, 0, 255]);
  await page.evaluate(async () => {
    document
      .getElementById('chart')
      ?.style.setProperty('--my-mark-color', 'green');
    await window.sonarStyle.refreshColors();
  });
  expect(await pixel(page, 1)).toEqual([0, 128, 0, 255]);
  expect(await page.evaluate(() => window.sonarStyle.errors)).toEqual([]);
  await page.evaluate(() => window.sonarStyle.renderer.dispose());
});
