import { expect, test } from '@playwright/test';
import type * as Scene from './interactionScene';
import type { ColumnData } from '../src/transport/DeltaSource';
import type * as Chrome from '../src/chart/ChromeLayout';
import type * as Viewport from '../src/render/RendererViewport';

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
for (const position of ['left', 'right']) {
  test(`${position} statistic headers stay aligned and pinned through virtual scrolling and search`, async ({
    page,
  }) => {
    await page.goto('/renderer-tests/');
    await page.evaluate(async dock => {
      const { interactionScene } = (await import(
        '/renderer-tests/interactionScene.tsx' as string
      )) as typeof Scene;
      window.legendScene = interactionScene({
        rows: 1000,
        groups: 100,
        chart: { legend: dock, legend_stats: ['last', 'count'] },
      });
      window.legendScene.model.keys.apply({
        type: 'snapshot',
        rows: {
          rowKeys: Float64Array.from({ length: 100 }, (_, i) => i),
          columns: new Map<string, ColumnData>([
            ['Kind', new Int32Array(100)],
            ['Layer', new Int32Array(100)],
            ['Axis', Array(100).fill('')],
            [
              'Id',
              BigInt64Array.from({ length: 100 }, (_, i) => BigInt(i + 1)),
            ],
            ['Key', Array.from({ length: 100 }, (_, i) => `group:${i}`)],
            ['Label', Array.from({ length: 100 }, (_, i) => `Group ${i}`)],
            ['Order', BigInt64Array.from({ length: 100 }, (_, i) => BigInt(i))],
            ['Stat_last', Array.from({ length: 100 }, (_, i) => `${i}.25`)],
            ['Stat_count', Array(100).fill('10')],
          ]),
        },
      });
    }, position);
    const header = page.getByTestId('sonar-legend-header');
    await expect(header).toBeVisible();
    const initial = await header.boundingBox();
    await page.locator('.sonar-legend-list').evaluate(element => {
      element.scrollTo({ top: element.scrollHeight });
    });
    const rows = page.getByTestId('sonar-legend-item');
    await expect.poll(() => rows.last().getAttribute('title')).toBe('Group 99');
    expect(await header.boundingBox()).toEqual(initial);
    await expect(rows.last()).toBeVisible();
    const edges = await header
      .locator('.sonar-legend-stat-name')
      .evaluateAll(elements =>
        elements.map(element => element.getBoundingClientRect().right)
      );
    expect(
      await rows
        .last()
        .locator('.sonar-legend-stat-value')
        .evaluateAll(elements =>
          elements.map(element => element.getBoundingClientRect().right)
        )
    ).toEqual(edges);
    await page.getByLabel('Search legend').fill('Group 99');
    await expect(rows).toHaveCount(1);
    expect(await header.boundingBox()).toEqual(initial);
    await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
  });
}

for (const position of ['top', 'bottom']) {
  for (const enabled of [true, false]) {
    test(`${position} search slot is compact and pinned (enabled=${enabled})`, async ({
      page,
    }) => {
      await page.goto('/renderer-tests/');
      await page.evaluate(
        async options => {
          const { interactionScene } = (await import(
            '/renderer-tests/interactionScene.tsx' as string
          )) as typeof Scene;
          window.legendScene = interactionScene({
            rows: 1000,
            groups: 100,
            chart: { legend: options.position, legend_search: options.enabled },
          });
        },
        { position, enabled }
      );
      await page.addStyleTag({
        content:
          '.sonar-legend-list::-webkit-scrollbar { width: 14px; height: 14px; }',
      });
      const legend = page.getByTestId('sonar-legend');
      const list = legend.locator('.sonar-legend-list');
      const search = page.getByLabel('Search legend');
      const rows = page.getByTestId('sonar-legend-item');
      await expect(rows.first()).toBeVisible();
      await expect(list).toHaveCSS('overflow-x', 'scroll');
      const bounds = await list.boundingBox();
      const host = await legend.boundingBox();
      await expect
        .poll(() =>
          page.evaluate(async () => {
            const { state, model } = window.legendScene;
            const chart = document.querySelector('#chart');
            if (
              !(chart instanceof HTMLDivElement) ||
              state.chrome === undefined
            ) {
              return false;
            }
            const { measureChrome } = (await import(
              '/src/chart/ChromeLayout.ts' as string
            )) as typeof Chrome;
            const { rendererViewport } = (await import(
              '/src/render/RendererViewport.ts' as string
            )) as typeof Viewport;
            const chartBounds = chart.getBoundingClientRect();
            const viewport = rendererViewport(
              state.chrome.axes,
              0,
              model.spec.options.legend,
              chartBounds.width,
              chartBounds.height,
              measureChrome(chart)
            );
            return viewport.height === state.chrome.viewport.height;
          })
        )
        .toBe(true);
      const plotBounds = await page.evaluate(
        () => window.legendScene.state.chrome?.viewport
      );
      expect(bounds).not.toBeNull();
      expect(host).not.toBeNull();
      if (bounds === null || host === null) throw new Error('Missing legend');
      let input = null;
      if (enabled) {
        await expect(search).toBeVisible();
        input = await search.boundingBox();
        if (input === null) throw new Error('Missing search');
        expect(input.width).toBeLessThanOrEqual(200);
        expect(bounds.x).toBeGreaterThanOrEqual(input.x + input.width);
        expect(input.y).toBeLessThan(bounds.y + bounds.height);
        expect(input.y + input.height).toBeGreaterThan(bounds.y);
        expect(host.height).toBeLessThan(65);
      } else {
        await expect(search).toHaveCount(0);
        expect(bounds.width).toBeGreaterThan(host.width - 4);
      }
      await list.evaluate(element => {
        element.scrollTo({ left: element.scrollWidth });
      });
      await expect
        .poll(() => rows.last().getAttribute('title'))
        .toBe('Group 99');
      await expect(rows.last()).toBeVisible();
      if (enabled) {
        expect(await search.boundingBox()).toEqual(input);
        await search.fill('Group 99');
        await expect(rows).toHaveCount(1);
        expect((await legend.boundingBox())?.height).toBe(host.height);
        await expect
          .poll(() =>
            page.evaluate(() => window.legendScene.state.chrome?.viewport)
          )
          .toEqual(plotBounds);
        expect(await search.boundingBox()).toEqual(input);
        expect((await list.boundingBox())?.width).toBe(bounds.width);
        await search.fill('no matching trace');
        await expect(rows).toHaveCount(0);
        expect((await legend.boundingBox())?.height).toBe(host.height);
        expect(
          await page.evaluate(() => window.legendScene.state.chrome?.viewport)
        ).toEqual(plotBounds);
        await search.fill('');
        await expect(rows.first()).toHaveAttribute('title', 'Group 0');
        expect((await legend.boundingBox())?.height).toBe(host.height);
      }
      await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
    });
  }
}
