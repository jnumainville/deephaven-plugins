import { expect, test } from '@playwright/test';
import type * as Scene from './interactionScene';
import type { ColumnData } from '../src/transport/DeltaSource';

for (const dark of [false, true]) {
  test(`theme-native legend is borderless with aligned statistics (${
    dark ? 'dark' : 'light'
  })`, async ({ page }) => {
    await page.goto('/renderer-tests/');
    await page.evaluate(async night => {
      const { interactionScene } = (await import(
        '/renderer-tests/interactionScene.tsx' as string
      )) as typeof Scene;
      const scene = interactionScene({
        rows: 100,
        groups: 3,
        chart: { last_value_labels: true, legend_stats: ['last', 'count'] },
      });
      scene.model.keys.apply({
        type: 'snapshot',
        rows: {
          rowKeys: Float64Array.of(0, 1, 2),
          columns: new Map<string, ColumnData>([
            ['Kind', Int32Array.of(0, 0, 0)],
            ['Layer', Int32Array.of(0, 0, 0)],
            ['Axis', ['', '', '']],
            ['Id', BigInt64Array.of(BigInt(1), BigInt(2), BigInt(3))],
            ['Key', ['group:0', 'group:1', 'group:2']],
            [
              'Label',
              [
                'A',
                'Longer strategy name extending beyond the default legend limit',
                'C',
              ],
            ],
            ['Order', BigInt64Array.of(BigInt(0), BigInt(1), BigInt(2))],
            ['Stat_last', ['12.5', '1234.56', '-0.125']],
            ['Stat_count', ['34', '33', '33']],
          ]),
        },
      });
      const chart = document.querySelector('#chart');
      if (!(chart instanceof HTMLElement)) throw new Error('Missing chart');
      chart.style.setProperty(
        '--dh-color-content-bg',
        night ? '#20242b' : '#ffffff'
      );
      chart.style.setProperty('--sn-foreground', night ? '#e4e7eb' : '#20242b');
      chart.style.setProperty('--sn-background', night ? '#20242b' : '#ffffff');
      chart.style.setProperty(
        'background-color',
        night ? '#20242b' : '#ffffff'
      );
    }, dark);
    const legend = page.getByTestId('sonar-legend');
    await expect(legend).toBeVisible();
    await expect(legend).toHaveCSS('border-top-color', 'rgba(0, 0, 0, 0)');
    const rows = page.getByTestId('sonar-legend-item');
    await expect(rows).toHaveCount(3);
    await expect(legend.getByTestId('sonar-legend-header')).toBeVisible();
    await expect(rows.locator('.sonar-legend-stat-name')).toHaveCount(0);
    await expect(legend.locator('.sonar-legend-stat-name')).toHaveCount(2);
    await expect(rows.first()).toHaveCSS('height', '40px');
    await expect(rows.first()).toHaveCSS('grid-template-columns', /.+/);
    await expect(legend.locator('.sonar-legend-stat-name').first()).toHaveCSS(
      'text-transform',
      'capitalize'
    );
    await expect(legend.locator('.sonar-legend-stat').first()).toHaveCSS(
      'text-align',
      'right'
    );
    const values = await legend
      .locator('.sonar-legend-stat-value')
      .evaluateAll(elements =>
        elements.map(element => element.getBoundingClientRect().right)
      );
    expect(values.length).toBe(6);
    expect(values[0]).toBe(values[2]);
    expect(values[2]).toBe(values[4]);
    expect(values[1]).toBe(values[3]);
    expect(values[3]).toBe(values[5]);
    const headers = await legend
      .locator('.sonar-legend-header .sonar-legend-stat-name')
      .evaluateAll(elements =>
        elements.map(element => element.getBoundingClientRect().right)
      );
    expect(headers).toEqual(values.slice(0, 2));
    const label = rows.nth(1).locator('.sonar-legend-label');
    await expect(label).toHaveCSS('text-overflow', 'ellipsis');
    await expect(label.locator('.sonar-legend-label-line')).toHaveCount(2);
    await expect(
      label.locator('.sonar-legend-label-line').last()
    ).toContainText('\u2026');
    expect(
      await label.evaluate(
        element => element.scrollWidth <= element.clientWidth + 1
      )
    ).toBe(true);
    await expect(rows.nth(1)).toHaveAttribute(
      'title',
      'Longer strategy name extending beyond the default legend limit'
    );
    await label.hover();
    await expect(label).toHaveCSS('max-width', '160px');
    await rows.first().hover();
    await expect(rows.first()).toHaveCSS('outline-style', 'none');
    await expect(rows.first()).not.toHaveCSS(
      'background-color',
      'rgba(0, 0, 0, 0)'
    );
    await rows.first().focus();
    await expect(rows.first()).toHaveCSS('outline-style', 'solid');
    await rows.first().evaluate(element => element.blur());
    await page.mouse.move(300, 400);
    await test.info().attach(`legend-${dark ? 'dark' : 'light'}`, {
      body: await page
        .locator('#chart')
        .screenshot({ path: test.info().outputPath('legend.png') }),
      contentType: 'image/png',
    });
    await page.getByTestId('sonar-legend-item').last().click();
    await expect(rows.last()).toHaveAttribute('aria-pressed', 'false');
    await expect(page.locator('#chart')).not.toHaveAttribute('data-error');
    await page.locator('.sonar-legend-label').evaluateAll(labels => {
      labels.forEach((element, i) => {
        element.replaceChildren(document.createTextNode(['A', 'B', 'C'][i]));
      });
    });
    // DOM filtering alone must not shrink an all-data measurement.
    expect((await legend.boundingBox())?.width).toBeGreaterThan(160);
  });
}
