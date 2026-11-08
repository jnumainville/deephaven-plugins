import { expect, test } from '@playwright/test';
import type * as Scene from './interactionScene';

declare global {
  interface Window {
    legendScene: ReturnType<typeof Scene.interactionScene>;
  }
}

test('search keeps all-data width, legend fills the height and isolation keeps styles', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { interactionScene } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as typeof Scene;
    window.legendScene = interactionScene({
      rows: 1000,
      groups: 100,
      chart: { by_style: ['color', 'symbol'], hover: 'x_unified' },
    });
  });
  const legend = page.getByTestId('sonar-legend');
  const rows = page.getByTestId('sonar-legend-item');
  await expect(rows.first()).toBeVisible();
  const width = (await legend.boundingBox())?.width;
  await page.getByLabel('Search legend').fill('Group 99');
  await expect(rows).toHaveCount(1);
  expect((await legend.boundingBox())?.width).toBe(width);
  const color = await rows
    .locator('.sonar-legend-swatch')
    .evaluate(element => getComputedStyle(element).backgroundColor);
  await rows.dblclick();
  await expect(rows).toHaveAttribute('aria-pressed', 'true');
  expect(
    await rows
      .locator('.sonar-legend-swatch')
      .evaluate(element => getComputedStyle(element).backgroundColor)
  ).toBe(color);
  await page.getByLabel('Search legend').fill('');
  await expect
    .poll(() =>
      page
        .locator('.sonar-legend-list')
        .evaluate(element => element.clientHeight)
    )
    .toBeGreaterThan(350);
  await page
    .locator('.sonar-legend-list')
    .evaluate(element => element.scrollTo({ top: element.scrollHeight }));
  await expect.poll(() => rows.last().getAttribute('title')).toBe('Group 99');
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
});

test('unified hover scrolls under the pointer without changing chart ranges', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { interactionScene } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as typeof Scene;
    window.legendScene = interactionScene({
      rows: 1000,
      groups: 100,
      chart: { hover: 'x_unified', legend: false },
    });
  });
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  await page.mouse.move(200, 150);
  const tooltip = page.getByRole('tooltip');
  await expect(page.getByTestId('sonar-tooltip-trace')).toHaveCount(100);
  const range = await page.evaluate(
    () => window.legendScene.state.chrome?.axes.map(axis => axis.scale)
  );
  await tooltip.hover({ position: { x: 20, y: 20 } });
  await page.mouse.wheel(0, 300);
  await expect
    .poll(() => tooltip.evaluate(element => element.scrollTop))
    .toBeGreaterThan(0);
  expect(
    await page.evaluate(
      () => window.legendScene.state.chrome?.axes.map(axis => axis.scale)
    )
  ).toEqual(range);
  await tooltip.focus();
  await page.keyboard.press('End');
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
});
