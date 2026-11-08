import { expect, test } from '@playwright/test';
import type * as Scene from './interactionScene';

declare global {
  interface Window {
    colorScene: ReturnType<typeof Scene.interactionScene>;
  }
}

for (const assignment of ['visible', 'persistent']) {
  test(`GPU and legend share consecutive colors and honor ${assignment} assignments`, async ({
    page,
  }) => {
    await page.goto('/renderer-tests/');
    await page.evaluate(async mode => {
      const { interactionScene } = (await import(
        '/renderer-tests/interactionScene.tsx' as string
      )) as typeof Scene;
      const scene = interactionScene({
        rows: 100,
        groups: 3,
        point: true,
        chart: { style_persistent: mode === 'persistent' },
      });
      window.colorScene = scene;
    }, assignment);
    const rows = page.getByTestId('sonar-legend-item');
    await expect(rows).toHaveCount(3);
    const swatches = rows.locator('.sonar-legend-swatch');
    await expect(swatches.nth(0)).toHaveCSS(
      'background-color',
      'rgb(99, 110, 250)'
    );
    await expect(swatches.nth(1)).toHaveCSS(
      'background-color',
      'rgb(239, 85, 59)'
    );
    await expect(swatches.nth(2)).toHaveCSS(
      'background-color',
      'rgb(0, 204, 150)'
    );
    await rows.first().click();
    await expect(rows.first()).toHaveAttribute('aria-pressed', 'false');
    await page.mouse.move(700, 450);
    const expected = [239, 85, 59];
    await expect(swatches.nth(1)).toHaveCSS(
      'background-color',
      `rgb(${expected.join(', ')})`
    );
    const png = await page.locator('canvas').screenshot();
    const pixel = await page.evaluate(async encoded => {
      const { colorScene } = window;
      const image = new Image();
      image.src = `data:image/png;base64,${encoded}`;
      await image.decode();
      const canvas = document.createElement('canvas');
      canvas.width = image.width;
      canvas.height = image.height;
      const context = canvas.getContext('2d');
      if (context === null) throw new Error('Missing pixel context');
      context.drawImage(image, 0, 0);
      const [x, y] = colorScene.point(50);
      return [
        ...context.getImageData(Math.round(x), Math.round(y), 1, 1).data,
      ].slice(0, 3);
    }, png.toString('base64'));
    expect(pixel).toEqual(expected);
    await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
  });
}
