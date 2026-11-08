import type { Page } from '@playwright/test';
import type { styleScene } from './styleScene';

declare global {
  interface Window {
    sonarStyle: Awaited<ReturnType<typeof styleScene>>;
  }
}

/** Sample composited GPU pixels at a data position and optional pixel offsets. */
export async function pixel(
  page: Page,
  x: number,
  dx = 0,
  dy = 0
): Promise<number[]> {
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
