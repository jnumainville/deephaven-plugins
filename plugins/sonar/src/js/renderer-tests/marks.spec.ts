import { expect, test, type Page } from '@playwright/test';
import type { markScene } from './markScene';

declare global {
  interface Window {
    sonarMark: Awaited<ReturnType<typeof markScene>>;
  }
}

/** Check geometry at known data coordinates, rather than only counting changed pixels. */
async function checkPoints(
  page: Page,
  png: Buffer,
  inside: readonly [number, number],
  outside: readonly [number, number],
  horizontal = false,
  logY = false
): Promise<void> {
  const hits = await page.evaluate(
    async ({ encoded, points, sideways, logarithmic }) => {
      const image = new Image();
      image.src = `data:image/png;base64,${encoded}`;
      await image.decode();
      const canvas = document.createElement('canvas');
      canvas.width = image.width;
      canvas.height = image.height;
      const context = canvas.getContext('2d');
      if (context === null) throw new Error('Missing readback context');
      context.drawImage(image, 0, 0);
      const { data } = context.getImageData(0, 0, canvas.width, canvas.height);
      const viewport = window.sonarMark.renderer.viewport(800, 500);
      return points.map(([x, y]) => {
        const pixelX = Math.round(viewport.x + (x / 4) * viewport.width);
        let fraction = y / 6;
        if (sideways) fraction = (y + 0.5) / 3;
        if (logarithmic) fraction = (Math.log10(y) + 1) / 2;
        const pixelY = Math.round(
          viewport.y + (1 - fraction) * viewport.height
        );
        let colored = false;
        for (let dy = -2; dy <= 2; dy += 1) {
          for (let dx = -2; dx <= 2; dx += 1) {
            const offset = ((pixelY + dy) * canvas.width + pixelX + dx) * 4;
            if (
              data[offset] < 240 ||
              data[offset + 1] < 240 ||
              data[offset + 2] < 240
            ) {
              colored = true;
            }
          }
        }
        return colored;
      });
    },
    {
      encoded: png.toString('base64'),
      points: [inside, outside],
      sideways: horizontal,
      logarithmic: logY,
    }
  );
  expect(hits).toEqual([true, false]);
}

for (const mark of [
  'bar',
  'area',
  'rect',
  'histogram',
  'heatmap',
  'ohlc',
  'candlestick',
  'rule',
]) {
  test(`renders ${mark} geometry and applies ticking coordinates`, async ({
    page,
  }) => {
    await page.goto('/renderer-tests/');
    await page.evaluate(async kind => {
      const { markScene: create } = (await import(
        '/renderer-tests/markScene.ts' as string
      )) as {
        markScene: typeof markScene;
      };
      window.sonarMark = await create(kind);
    }, mark);
    const before = await page.locator('canvas').screenshot();
    const checks: Record<
      string,
      readonly [readonly [number, number], readonly [number, number]]
    > = {
      bar: [
        [1, 0.5],
        [1, 2],
      ],
      area: [
        [1.5, 1],
        [1.5, 4],
      ],
      rect: [
        [1.3, 0.5],
        [0.5, 0.5],
      ],
      histogram: [
        [1.3, 0.5],
        [0.5, 0.5],
      ],
      heatmap: [
        [1, 1],
        [1, 4],
      ],
      ohlc: [
        [0.8, 1],
        [1.3, 1],
      ],
      candlestick: [
        [1.1, 2],
        [1.4, 2],
      ],
      rule: [
        [1, 5],
        [1.5, 5],
      ],
    };
    await checkPoints(page, before, checks[mark][0], checks[mark][1]);
    const colored = await page.evaluate(async encoded => {
      const image = new Image();
      image.src = `data:image/png;base64,${encoded}`;
      await image.decode();
      const canvas = document.createElement('canvas');
      canvas.width = image.width;
      canvas.height = image.height;
      const context = canvas.getContext('2d');
      if (context === null) throw new Error('Missing readback context');
      context.drawImage(image, 0, 0);
      const { data } = context.getImageData(0, 0, canvas.width, canvas.height);
      let count = 0;
      for (let i = 0; i < data.length; i += 4) {
        if (data[i] < 240 || data[i + 1] < 240 || data[i + 2] < 240) count += 1;
      }
      return count;
    }, before.toString('base64'));
    expect(colored).toBeGreaterThan(
      ['ohlc', 'rule'].includes(mark) ? 500 : 3000
    );
    await page.evaluate(() => window.sonarMark.tick());
    if (mark !== 'rule') {
      expect((await page.locator('canvas').screenshot()).equals(before)).toBe(
        false
      );
    }
    expect(await page.evaluate(() => window.sonarMark.errors)).toEqual([]);
    await page.evaluate(() => window.sonarMark.renderer.dispose());
  });
}

for (const direction of ['up', 'down', 'left', 'right']) {
  test(`area gradient paints custom stops in the ${direction} direction`, async ({
    page,
  }, testInfo) => {
    await page.goto('/renderer-tests/');
    const pixels = await page.evaluate(async gradientDirection => {
      const { markScene: create } = (await import(
        '/renderer-tests/markScene.ts' as string
      )) as { markScene: typeof markScene };
      const scene = await create('area', 'linear', false, false, false, {
        fill_gradient: ['red', 'blue'],
        fill_gradient_direction: gradientDirection,
      });
      window.sonarMark = scene;
      const image = new Image();
      image.src = scene.canvas.toDataURL();
      await image.decode();
      const canvas = document.createElement('canvas');
      canvas.width = image.width;
      canvas.height = image.height;
      const context = canvas.getContext('2d')!;
      context.drawImage(image, 0, 0);
      const viewport = scene.renderer.viewport(800, 500);
      /** Sample inside the area using exact data coordinates on fixed axes. */
      const pixel = (x: number, y: number): number[] => [
        ...context.getImageData(
          Math.round(viewport.x + (x / 4) * viewport.width),
          Math.round(viewport.y + (1 - y / 6) * viewport.height),
          1,
          1
        ).data,
      ];
      return {
        low: pixel(2, 0.6),
        high: pixel(2, 2.4),
        left: pixel(1.25, 0.5),
        right: pixel(2.75, 0.5),
        midpointLeft: pixel(1.25, 0.75),
        midpointRight: pixel(2.75, 1.125),
      };
    }, direction);
    if (direction === 'up' || direction === 'down') {
      const [red, blue] =
        direction === 'up'
          ? [pixels.low, pixels.high]
          : [pixels.high, pixels.low];
      expect(red[0]).toBeGreaterThan(red[2] + 100);
      expect(blue[2]).toBeGreaterThan(blue[0] + 100);
      for (const middle of [pixels.midpointLeft, pixels.midpointRight]) {
        expect(Math.abs(middle[0] - middle[2])).toBeLessThan(8);
      }
    } else {
      const [red, blue] =
        direction === 'right'
          ? [pixels.left, pixels.right]
          : [pixels.right, pixels.left];
      expect(red[0]).toBeGreaterThan(red[2] + 60);
      expect(blue[2]).toBeGreaterThan(blue[0] + 60);
    }
    await page.screenshot({
      path: testInfo.outputPath(`area-${direction}.png`),
    });
    await page.evaluate(() => window.sonarMark.tick());
    expect(await page.evaluate(() => window.sonarMark.errors)).toEqual([]);
    await page.evaluate(() => window.sonarMark.renderer.dispose());
  });
}

for (const mark of ['bar', 'area', 'histogram']) {
  test(`clips ${mark} zero baselines to the floor on logarithmic axes`, async ({
    page,
  }) => {
    await page.goto('/renderer-tests/');
    await page.evaluate(async kind => {
      const { markScene: create } = (await import(
        '/renderer-tests/markScene.ts' as string
      )) as { markScene: typeof markScene };
      window.sonarMark = await create(kind, 'linear', false, true);
    }, mark);
    await checkPoints(
      page,
      await page.locator('canvas').screenshot(),
      [1.3, 0.2],
      [0.25, 0.2],
      false,
      true
    );
    expect(await page.evaluate(() => window.sonarMark.errors)).toEqual([]);
    await page.evaluate(() => window.sonarMark.renderer.dispose());
  });
}

test('composites gridlines behind opaque bars while keeping axis labels above', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { markScene: create } = (await import(
      '/renderer-tests/markScene.ts' as string
    )) as { markScene: typeof markScene };
    window.sonarMark = await create('bar', 'linear', false, false, true);
  });
  await expect(page.getByTestId('sonar-grid-line')).toHaveCount(2);
  await expect(page.locator('.sonar-axes text')).toHaveCount(2);
  const png = await page.locator('#chart').screenshot();
  const colors = await page.evaluate(async encoded => {
    const image = new Image();
    image.src = `data:image/png;base64,${encoded}`;
    await image.decode();
    const canvas = document.createElement('canvas');
    canvas.width = image.width;
    canvas.height = image.height;
    const context = canvas.getContext('2d');
    if (context === null) throw new Error('Missing readback context');
    context.drawImage(image, 0, 0);
    const viewport = window.sonarMark.renderer.viewport(800, 500);
    return [0.5, 5].map(y => [
      ...context.getImageData(
        Math.floor(viewport.x + 0.25 * viewport.width),
        Math.floor(viewport.y + (1 - y / 6) * viewport.height),
        1,
        1
      ).data,
    ]);
  }, png.toString('base64'));
  expect(colors[0]).toEqual([255, 0, 0, 255]);
  expect(colors[1][2]).toBe(255);
  expect(colors[1][0]).toBeLessThan(240);
  expect(colors[1][1]).toBeLessThan(240);
  expect(await page.evaluate(() => window.sonarMark.errors)).toEqual([]);
  await page.evaluate(() => window.sonarMark.renderer.dispose());
});

for (const shape of ['hv', 'vh', 'hvh', 'spline']) {
  test(`renders ${shape} line paths distinctly from linear paths`, async ({
    page,
  }) => {
    await page.goto('/renderer-tests/');
    await page.evaluate(async lineShape => {
      const { markScene: create } = (await import(
        '/renderer-tests/markScene.ts' as string
      )) as {
        markScene: typeof markScene;
      };
      window.sonarMark = await create('line', lineShape);
    }, shape);
    const shaped = await page.locator('canvas').screenshot();
    const checks: Record<
      string,
      readonly [readonly [number, number], readonly [number, number]]
    > = {
      hv: [
        [1.5, 1],
        [1.5, 2],
      ],
      vh: [
        [1, 2],
        [1.5, 2],
      ],
      hvh: [
        [1.5, 2],
        [1.2, 2],
      ],
      spline: [
        [1.4375, 2.0625],
        [1.5, 1],
      ],
    };
    await checkPoints(page, shaped, checks[shape][0], checks[shape][1]);
    expect(await page.evaluate(() => window.sonarMark.errors)).toEqual([]);
    await page.evaluate(() => window.sonarMark.renderer.dispose());
    await page.evaluate(async () => {
      document.querySelector('canvas')?.remove();
      const { markScene: create } = (await import(
        '/renderer-tests/markScene.ts' as string
      )) as {
        markScene: typeof markScene;
      };
      window.sonarMark = await create('line');
    });
    expect((await page.locator('canvas').screenshot()).equals(shaped)).toBe(
      false
    );
    await page.evaluate(() => window.sonarMark.renderer.dispose());
  });
}

test('draws horizontal bars from categorical y coordinates and numeric x baselines', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { markScene: create } = (await import(
      '/renderer-tests/markScene.ts' as string
    )) as {
      markScene: typeof markScene;
    };
    window.sonarMark = await create('bar', 'linear', true);
  });
  await checkPoints(
    page,
    await page.locator('canvas').screenshot(),
    [0.5, 0],
    [2, 0],
    true
  );
  const before = await page.locator('canvas').screenshot();
  await page.evaluate(() => window.sonarMark.tick());
  expect((await page.locator('canvas').screenshot()).equals(before)).toBe(
    false
  );
  expect(await page.evaluate(() => window.sonarMark.errors)).toEqual([]);
  await page.evaluate(() => window.sonarMark.renderer.dispose());
});
