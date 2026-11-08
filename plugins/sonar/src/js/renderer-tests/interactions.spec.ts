import { expect, test, type Page } from '@playwright/test';
import type * as Entry from './entry';
import type * as Hits from '../src/chart/HitValues';
import type * as Values from '../src/render/values';
import type * as InteractionScene from './interactionScene';
import type * as Chrome from '../src/chart/ChromeLayout';
import type * as Viewport from '../src/render/RendererViewport';

declare global {
  interface Window {
    sonarInteractions: ReturnType<typeof InteractionScene.interactionScene>;
    sonarPickScene: Awaited<ReturnType<typeof Entry.scene>>;
  }
}

async function openScene(
  page: Page,
  options: Parameters<typeof InteractionScene.interactionScene>[0]
): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(async serialized => {
    const { interactionScene: create } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as typeof InteractionScene;
    const config: Entry.SceneOptions = JSON.parse(serialized);
    window.sonarInteractions = create(config);
  }, JSON.stringify(options));
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  await expect(page.getByTestId('sonar-legend-item').first()).toBeVisible();
  await settled(page);
}

async function settled(page: Page): Promise<void> {
  await expect
    .poll(() =>
      page.evaluate(async () => {
        const { state, model } = window.sonarInteractions;
        const host = document.querySelector('#chart');
        if (!(host instanceof HTMLDivElement) || state.chrome === undefined) {
          return false;
        }
        const { measureChrome } = (await import(
          '/src/chart/ChromeLayout.ts' as string
        )) as typeof Chrome;
        const { rendererViewport } = (await import(
          '/src/render/RendererViewport.ts' as string
        )) as typeof Viewport;
        const bounds = host.getBoundingClientRect();
        const viewport = rendererViewport(
          state.chrome.axes,
          0,
          model.spec.options.legend,
          bounds.width,
          bounds.height,
          measureChrome(host)
        );
        return (
          viewport.width === state.chrome.viewport.width &&
          viewport.height === state.chrome.viewport.height
        );
      })
    )
    .toBe(true);
}

async function sample(page: Page, slot: number): Promise<number> {
  const png = await page.locator('canvas').screenshot();
  return page.evaluate(
    async ({ encoded, index }) => {
      const image = new Image();
      image.src = `data:image/png;base64,${encoded}`;
      await image.decode();
      const canvas = document.createElement('canvas');
      canvas.width = image.width;
      canvas.height = image.height;
      const context = canvas.getContext('2d');
      if (context === null) throw new Error('Missing pixel readback');
      context.drawImage(image, 0, 0);
      const [x, y] = window.sonarInteractions.point(index);
      const pixel = context.getImageData(
        Math.round(x),
        Math.round(y),
        1,
        1
      ).data;
      return 255 - pixel[0] + (255 - pixel[1]) + (255 - pixel[2]);
    },
    { encoded: png.toString('base64'), index: slot }
  );
}

test('legend highlighting can be disabled or use a custom dim opacity', async ({
  page,
}) => {
  await openScene(page, {
    rows: 100,
    groups: 2,
    point: true,
    chart: { legend_highlight: false },
  });
  const original = await sample(page, 71);
  expect(original).toBeGreaterThan(100);
  await page.getByTestId('sonar-legend-item').first().hover();
  expect(await sample(page, 71)).toBe(original);
  await page.evaluate(() => window.sonarInteractions.close());
  await openScene(page, { rows: 100, groups: 2, point: true });
  await page.getByTestId('sonar-legend-item').first().hover();
  const dim = await sample(page, 71);
  await page.evaluate(() => window.sonarInteractions.close());
  await openScene(page, {
    rows: 100,
    groups: 2,
    point: true,
    chart: { legend_dim_opacity: 0.8 },
  });
  await page.getByTestId('sonar-legend-item').first().hover();
  const custom = await sample(page, 71);
  expect(dim / original).toBeCloseTo(0.3, 1);
  expect(custom / original).toBeCloseTo(0.8, 1);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('right legend and last labels remain separated after font and viewport resizing', async ({
  page,
}) => {
  await openScene(page, {
    rows: 100,
    groups: 3,
    chart: { last_value_labels: true, legend_stats: ['last', 'min', 'max'] },
  });
  for (const width of [900, 650]) {
    await page.locator('#chart').evaluate((host, value) => {
      host.style.setProperty('width', `${value}px`);
      host.style.setProperty('--sn-font', '18px sans-serif');
      host.style.setProperty('--sn-legend-row-height', '38px');
    }, width);
    await expect
      .poll(() =>
        page.evaluate(() => {
          const legend = document
            .querySelector('.sonar-legend')
            ?.getBoundingClientRect();
          const texts = [
            ...document.querySelectorAll('.sonar-last-values text'),
          ];
          const viewport = window.sonarInteractions.state.chrome?.viewport;
          return (
            legend !== undefined &&
            viewport !== undefined &&
            texts.length === 3 &&
            texts.every(text => {
              const bounds = text.getBoundingClientRect();
              return bounds.right < legend.left && bounds.left > viewport.x;
            })
          );
        })
      )
      .toBe(true);
    await expect(page.getByTestId('sonar-legend-item').first()).toHaveCSS(
      'height',
      '38px'
    );
    expect(
      await page.evaluate(() => window.sonarInteractions.state.errors)
    ).toEqual([]);
  }
  await page.evaluate(() => window.sonarInteractions.close());
});

for (const position of ['top', 'bottom']) {
  test(`${position} legend is horizontal, docked outside the plot and virtually scrolls 500 traces`, async ({
    page,
  }) => {
    await openScene(page, {
      rows: 100,
      groups: 3,
      chart: { legend: position, last_value_labels: true },
    });
    const items = page.getByTestId('sonar-legend-item');
    const first = await items.nth(0).boundingBox();
    const second = await items.nth(1).boundingBox();
    if (first === null || second === null) {
      throw new Error('Missing legend bounds');
    }
    expect(first?.y).toBe(second?.y);
    expect(second.x).toBeGreaterThan(first.x);
    await expect
      .poll(() =>
        page.evaluate(dock => {
          const bounds = document
            .querySelector('.sonar-legend')
            ?.getBoundingClientRect();
          const host = document
            .querySelector('#chart')
            ?.getBoundingClientRect();
          const viewport = window.sonarInteractions.state.chrome?.viewport;
          if (
            bounds === undefined ||
            host === undefined ||
            viewport === undefined
          ) {
            return false;
          }
          return dock === 'top'
            ? bounds.bottom < host.top + viewport.y
            : bounds.top > host.top + viewport.y + viewport.height;
        }, position)
      )
      .toBe(true);
    await page.evaluate(() => window.sonarInteractions.close());
    await openScene(page, {
      rows: 1000,
      groups: 500,
      chart: { legend: position },
    });
    await expect.poll(() => items.count()).toBeLessThanOrEqual(12);
    await page.locator('.sonar-legend-list').evaluate(list => {
      list.scrollTo({ left: list.scrollWidth });
    });
    await expect
      .poll(() => items.last().getAttribute('title'))
      .toBe('Group 499');
    expect(await items.count()).toBeLessThanOrEqual(12);
    await page.getByLabel('Search legend').fill('Group 499');
    await expect(items).toHaveCount(1);
    await items.click({ force: true });
    await expect(items).toHaveAttribute('aria-pressed', 'false');
    expect(
      await page.evaluate(() => window.sonarInteractions.state.errors)
    ).toEqual([]);
    await page.evaluate(() => window.sonarInteractions.close());
  });
}

test('raster picks exact visible slots, excludes hidden groups and allocates lazily', async ({
  page,
}) => {
  await page.goto('/renderer-tests/');
  const result = await page.evaluate(async () => {
    const { scene: createScene } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    const value = await createScene({ rows: 100, groups: 2, point: true });
    window.sonarPickScene = value;
    const { normalized } = (await import(
      '/src/chart/HitValues.ts' as string
    )) as typeof Hits;
    const { channelReader } = (await import(
      '/src/render/values.ts' as string
    )) as typeof Values;
    const group = [...value.renderer.groups.values()][0];
    const slot = group.slots[20];
    const layer = value.model.spec.layers[0];
    const { axes } = value.renderer;
    const xAxis = axes.get(layer.x_axis);
    const yAxis = axes.get(layer.y_axis);
    if (xAxis === undefined || yAxis === undefined) {
      throw new Error('Missing axes');
    }
    const v = value.renderer.viewport(800, 500);
    const x =
      v.x +
      normalized(
        channelReader(value.model.arena, layer.channels.x)(slot),
        xAxis
      ) *
        v.width;
    const y =
      v.y +
      (1 -
        normalized(
          channelReader(value.model.arena, layer.channels.y)(slot),
          yAxis
        )) *
        v.height;
    const before = value.backend.bytes;
    const picked = await value.backend.pick(x, y);
    const after = value.backend.bytes;
    value.renderer.hidden.add(group.id);
    value.renderer.draw(800, 500, 1, {
      background: [1, 1, 1, 1],
      foreground: 'black',
      grid: 'gray',
      font: '12px sans-serif',
      lineWidth: 2,
      pointRadius: 3,
      palette: [[1, 0, 0, 1]],
    });
    const hidden = await value.backend.pick(x, y);
    await value.backend.completed();
    const { errors } = value;
    value.renderer.dispose();
    return { before, after, picked, hidden, slot, errors };
  });
  expect(result.picked).toBe(result.slot);
  expect(result.hidden).toBeUndefined();
  expect(result.after - result.before).toBe(800 * 500 * 4 + 256);
  expect(result.errors).toEqual([]);
});

test('x unified hover lists visible traces, survives ticks and legend toggle/isolate', async ({
  page,
}) => {
  await openScene(page, {
    rows: 100,
    groups: 2,
    chart: {
      hover: 'x_unified',
      hover_template: '%{label}: %{x} / %{y}',
      crosshair: true,
    },
  });
  const point = await page.evaluate(() => window.sonarInteractions.point(20));
  await page.mouse.move(point[0], point[1]);
  await expect(page.getByTestId('sonar-tooltip-trace')).toHaveCount(2);
  await expect(page.getByRole('tooltip')).toHaveClass(/custom-tooltip/);
  const before = await page.getByRole('tooltip').innerText();
  await page.evaluate(() => window.sonarInteractions.model.tick(100, 0.25));
  await expect
    .poll(() => page.getByRole('tooltip').innerText())
    .not.toBe(before);
  const item = page.getByTestId('sonar-legend-item').first();
  await item.click();
  await expect(item).toHaveAttribute('aria-pressed', 'false');
  await page.mouse.move(point[0], point[1]);
  await expect(page.getByTestId('sonar-tooltip-trace')).toHaveCount(1);
  await item.dblclick();
  await expect(item).toHaveAttribute('aria-pressed', 'true');
  await expect(page.getByTestId('sonar-legend-item').nth(1)).toHaveAttribute(
    'aria-pressed',
    'false'
  );
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
  await page.evaluate(() => window.sonarInteractions.close());
});

test('closest hover and click carry row identity; legend callbacks can cancel', async ({
  page,
}) => {
  await openScene(page, {
    rows: 100,
    groups: 1,
    point: true,
    chart: {
      hover: 'closest',
      events: ['on_click', 'on_hover', 'on_unhover', 'on_legend_click'],
    },
  });
  const point = await page.evaluate(() => window.sonarInteractions.point(20));
  await page.mouse.move(point[0], point[1]);
  await expect(page.getByRole('tooltip')).toBeVisible();
  await page.mouse.click(point[0], point[1]);
  await expect
    .poll(() => page.evaluate(() => window.sonarInteractions.messages))
    .toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: 'on_click',
          payload: expect.objectContaining({
            row: '20',
            values: expect.objectContaining({ x: '20' }),
          }),
        }),
      ])
    );
  await page.evaluate(() => window.sonarInteractions.accept(false));
  const item = page.getByTestId('sonar-legend-item');
  await item.click();
  await page.waitForTimeout(300);
  await expect(item).toHaveAttribute('aria-pressed', 'true');
  await page.evaluate(() => window.sonarInteractions.accept(true));
  await item.click();
  await expect(item).toHaveAttribute('aria-pressed', 'false');
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
  await page.evaluate(() => window.sonarInteractions.close());
});

test('view preset does not activate hover and a 500-group legend stays virtualized', async ({
  page,
}) => {
  await openScene(page, {
    rows: 1000,
    groups: 500,
    chart: { interactive: 'view' },
  });
  const capacity = await page
    .locator('.sonar-legend-list')
    .evaluate(element => Math.ceil(element.clientHeight / 40) + 4);
  expect(
    await page.getByTestId('sonar-legend-item').count()
  ).toBeLessThanOrEqual(capacity);
  await page.getByRole('textbox', { name: 'Search legend' }).fill('Group 499');
  await expect(page.getByTestId('sonar-legend-item')).toHaveCount(1);
  await expect(page.getByTestId('sonar-legend-item')).toContainText(
    'Group 499'
  );
  await page.mouse.move(300, 250);
  await page.waitForTimeout(100);
  await expect(page.getByRole('tooltip')).toHaveCount(0);
  await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
  await page.evaluate(() => window.sonarInteractions.close());
});
