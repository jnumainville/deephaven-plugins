import { expect, test } from '@playwright/test';
import type { styleScene } from './styleScene';
import { pixel } from './stylePixels';

test('by_style distinguishes groups with color and symbol; disabling it retains uniform defaults', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { styleScene: create } = (await import(
      '/renderer-tests/styleScene.ts' as string
    )) as { styleScene: typeof styleScene };
    window.sonarStyle = await create({
      groups: true,
      by_style: ['color', 'symbol'],
    });
  });
  expect(await pixel(page, 1)).toEqual([255, 0, 0, 255]);
  expect(await pixel(page, 2)).toEqual([0, 0, 255, 255]);
  expect(await pixel(page, 3)).toEqual([0, 128, 0, 255]);
  expect(await pixel(page, 1, 9, 9)).toEqual([255, 255, 255, 255]);
  expect(await pixel(page, 2, 9, 9)).toEqual([0, 0, 255, 255]);
  expect(await pixel(page, 3, 9, 9)).toEqual([255, 255, 255, 255]);
  expect(await page.evaluate(() => window.sonarStyle.errors)).toEqual([]);
  await page.evaluate(() => window.sonarStyle.renderer.dispose());
  await page.reload();
  await page.evaluate(async () => {
    const { styleScene: create } = (await import(
      '/renderer-tests/styleScene.ts' as string
    )) as { styleScene: typeof styleScene };
    window.sonarStyle = await create({ groups: true, by_style: [] });
  });
  for (const x of [1, 2, 3]) {
    expect(await pixel(page, x)).toEqual([255, 0, 0, 255]);
    expect(await pixel(page, x, 9, 9)).toEqual([255, 255, 255, 255]);
  }
  expect(await page.evaluate(() => window.sonarStyle.errors)).toEqual([]);
  await page.evaluate(() => window.sonarStyle.renderer.dispose());
});

test('multi-style dictionary changes recolor and resize; null/removal restores literal defaults', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { styleScene: create } = (await import(
      '/renderer-tests/styleScene.ts' as string
    )) as { styleScene: typeof styleScene };
    window.sonarStyle = await create({
      style_keys: true,
      color: 'red',
      size: 4,
    });
  });
  expect(await pixel(page, 1)).toEqual([255, 0, 0, 255]);
  expect(await pixel(page, 1, 7)).toEqual([255, 255, 255, 255]);
  await page.evaluate(() =>
    window.sonarStyle.recolor({ color: 'blue', size: 12, opacity: 1 })
  );
  expect(await pixel(page, 1)).toEqual([0, 0, 255, 255]);
  expect(await pixel(page, 1, 7)).toEqual([0, 0, 255, 255]);
  await page.evaluate(() =>
    window.sonarStyle.recolor({ color: null, size: null, opacity: null })
  );
  expect(await pixel(page, 1)).toEqual([255, 0, 0, 255]);
  expect(await pixel(page, 1, 7)).toEqual([255, 255, 255, 255]);
  await page.evaluate(() => window.sonarStyle.recolor({}));
  expect(await pixel(page, 1)).toEqual([255, 0, 0, 255]);
  expect(await page.evaluate(() => window.sonarStyle.errors)).toEqual([]);
  await page.evaluate(() => window.sonarStyle.renderer.dispose());
});
