import { expect, test, type Page } from '@playwright/test';
import type { interactionScene } from './interactionScene';
import type { SceneModel } from './entry';
import type { Channel, Spec } from '../src/spec/sonar-spec';

declare global {
  interface Window {
    sonarAnnotations: ReturnType<typeof interactionScene>;
  }
}

/** Mount annotation-only figures with the production controller, events and export. */
async function open(
  page: Page,
  mark: string,
  rows = 3,
  defaults = false
): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(
    async ({ kind, count, unstyled }) => {
      const { SceneModel: Model } = (await import(
        '/renderer-tests/entry.ts' as string
      )) as {
        SceneModel: typeof SceneModel;
      };
      const { interactionScene: create } = (await import(
        '/renderer-tests/interactionScene.tsx' as string
      )) as {
        interactionScene: typeof interactionScene;
      };
      const original = new Model({ rows: 0 }).spec;
      /** Match the normalized Python annotation channel contract. */
      const channel = (slot: string): Channel => ({
        column: slot,
        slot,
        type: 'f64',
        dtype: 'double',
      });
      const channels: Record<string, Channel> = {
        x: channel('F1'),
        y: channel('F0'),
      };
      if (kind === 'band' || kind === 'rect') channels.y2 = channel('F2');
      if (kind === 'rect') channels.x2 = channel('F3');
      if (kind === 'band' || kind === 'rule') delete channels.x;
      if (kind === 'text') {
        channels.text = {
          column: 'Text',
          slot: 'C0',
          type: 'cat',
          dtype: 'java.lang.String',
        };
      }
      const spec: Spec = {
        ...original,
        options: {
          legend: false,
          hover: false,
          toolbar: true,
          context_menu: false,
        },
        layers: [
          {
            ...original.layers[0],
            by: [],
            by_types: [],
            mark: kind,
            channels,
            options: {
              annotation: true,
              show_legend: false,
              ...(unstyled ? {} : { color: '#e00000', font_size: 20 }),
              events: ['on_annotation_click'],
            },
          },
        ],
        panes: [
          {
            ...original.panes[0],
            axes: {
              x: {
                type: 'linear',
                side: null,
                options: { range: [-0.125, Math.max(0.375, count * 0.125)] },
              },
              y: { type: 'linear', side: null, options: { range: [-2, 2] } },
            },
          },
        ],
      };
      window.sonarAnnotations = create({
        spec,
        rows: count,
        groups: 1,
        doubleOrigin: 0,
        textLabels:
          kind === 'text' ? ['Entry', 'Exit\nprice', 'Reference'] : undefined,
      });
    },
    { kind: mark, count: rows, unstyled: defaults }
  );
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  await expect(page.getByTestId('toolbar-reset')).toBeVisible();
  await page.evaluate(() =>
    window.sonarAnnotations.controller.png().then(() => undefined)
  );
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
}

/** Read the real PNG and find a glyph pixel near a known annotation position. */
async function ink(
  page: Page,
  slot: number
): Promise<{ count: number; coverage: number; x: number; y: number }> {
  return page.evaluate(async index => {
    const scene = window.sonarAnnotations;
    const image = await createImageBitmap(await scene.controller.png());
    const canvas = document.createElement('canvas');
    canvas.width = image.width;
    canvas.height = image.height;
    const context = canvas.getContext('2d');
    if (context === null) throw new Error('Missing readback context');
    context.drawImage(image, 0, 0);
    image.close();
    const [centerX, centerY] = scene.point(index);
    const x = Math.round(centerX * devicePixelRatio) - 70;
    const y = Math.round(centerY * devicePixelRatio) - 40;
    const { data } = context.getImageData(x, y, 140, 80);
    let count = 0;
    let coverage = 0;
    let first = -1;
    for (let i = 0; i < data.length; i += 4) {
      coverage +=
        (((Math.max(data[i], data[i + 1], data[i + 2]) -
          Math.min(data[i], data[i + 1], data[i + 2])) /
          255) *
          data[i + 3]) /
        255;
      if (
        Math.max(data[i], data[i + 1], data[i + 2]) -
          Math.min(data[i], data[i + 1], data[i + 2]) >
          60 &&
        data[i + 3] > 80
      ) {
        count += 1;
        if (first < 0) first = i / 4;
      }
    }
    return {
      count,
      coverage,
      x: (x + (first % 140)) / devicePixelRatio,
      y: (y + Math.floor(first / 140)) / devicePixelRatio,
    };
  }, slot);
}

test('default-styled live text renders and remains visible after ticking', async ({
  page,
}) => {
  await open(page, 'text', 3, true);
  expect((await ink(page, 1)).count).toBeGreaterThan(50);
  await page.evaluate(() => window.sonarAnnotations.model.tick(3, 0.7));
  await expect
    .poll(() => ink(page, 1).then(value => value.count))
    .toBeGreaterThan(50);
  expect(
    await page.evaluate(() => window.sonarAnnotations.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarAnnotations.close());
});

test('GPU text is legible, exported, clickable without hover and follows coordinate deltas', async ({
  page,
}) => {
  await open(page, 'text');
  const before = await ink(page, 1);
  expect(before.count).toBeGreaterThan(150);
  await page.mouse.click(before.x, before.y);
  await expect
    .poll(() => page.evaluate(() => window.sonarAnnotations.messages))
    .toContainEqual(
      expect.objectContaining({
        name: 'on_annotation_click',
        payload: expect.objectContaining({
          row: '1',
          values: expect.objectContaining({ text: 'Exit\nprice' }),
        }),
      })
    );
  await page.evaluate(() => window.sonarAnnotations.model.tick(3, 0.7));
  await expect
    .poll(() => ink(page, 1).then(value => Math.abs(value.y - before.y)))
    .toBeGreaterThan(20);
  expect((await ink(page, 1)).count).toBeGreaterThan(150);
  await page.screenshot({
    path: test.info().outputPath('annotations-text.png'),
  });

  expect(
    await page.evaluate(() => window.sonarAnnotations.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarAnnotations.close());
});

test('live-edge text stays inside its pane without clipping the label', async ({
  page,
}) => {
  await open(page, 'text', 1);
  const counts: number[] = [];
  for (const x of [0.125, 0.374]) {
    await page.evaluate(value => {
      const scene = window.sonarAnnotations;
      const columns = new Map(
        [...scene.model.arena.columns].map(([name, values]) => [
          name,
          values.slice(0, 1),
        ])
      );
      columns.set('F1', new Float64Array([value]));
      scene.model.replace({ rowKeys: new Float64Array([0]), columns });
    }, x);
    counts.push((await ink(page, 0)).coverage);
    await page.screenshot({ path: test.info().outputPath(`label-${x}.png`) });
  }
  expect(counts[0]).toBeGreaterThan(100);
  expect(counts[1]).toBeGreaterThanOrEqual(counts[0] * 0.95);
  await page.evaluate(() => window.sonarAnnotations.close());
});
for (const mark of ['rule', 'band', 'rect']) {
  test(`${mark} annotation spans the expected geometry and delivers its row`, async ({
    page,
  }) => {
    await open(page, mark, 1);
    const [x, y] = await page.evaluate(() => window.sonarAnnotations.point(0));
    await page.mouse.click(
      x + (mark === 'rect' ? 8 : 0),
      y + (mark === 'rule' ? 0 : 8)
    );
    await expect
      .poll(() => page.evaluate(() => window.sonarAnnotations.messages))
      .toContainEqual(
        expect.objectContaining({
          name: 'on_annotation_click',
          payload: expect.objectContaining({ row: '0' }),
        })
      );
    expect(
      await page.evaluate(() => window.sonarAnnotations.state.errors)
    ).toEqual([]);
    await page.evaluate(() => window.sonarAnnotations.close());
  });
}

test('10k annotation rows render and tick without replacing their arena', async ({
  page,
}) => {
  await open(page, 'scatter', 10_000);
  const before = await page.locator('canvas').screenshot();
  await page.evaluate(() => window.sonarAnnotations.model.tick(100, 1));
  await expect
    .poll(async () =>
      (await page.locator('canvas').screenshot()).equals(before)
    )
    .toBe(false);
  expect(
    await page.evaluate(() => window.sonarAnnotations.model.arena.size)
  ).toBe(10_000);
  expect(
    await page.evaluate(() => window.sonarAnnotations.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarAnnotations.close());
});
