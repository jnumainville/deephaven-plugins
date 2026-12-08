import { expect, test, type Page } from '@playwright/test';
import type { interactionScene } from './interactionScene';
import type { ViewAction } from '../src/model/ViewMessages';

type Scene = ReturnType<typeof interactionScene>;

declare global {
  interface Window {
    sonarView: Scene;
    sonarX: () => [string, string];
  }
}

/** Mount one controlled two-group chart and expose its visible x range. */
async function open(page: Page): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { interactionScene: create } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as { interactionScene: typeof interactionScene };
    const { scaleValue } = await import('/src/render/AxisScale.ts' as string);
    const { wallValue } = await import(
      '/src/render/CalendarScale.ts' as string
    );
    window.sonarView = create({
      rows: 100,
      groups: 2,
      point: true,
      byValues: true,
    });
    window.sonarView.model.controlled = true;
    window.sonarX = () => {
      const axis = window.sonarView.state.chrome?.axes.find(
        value => value.dimension === 'x'
      );
      if (axis === undefined) throw new Error('Chart not ready');
      const { scale } = axis;
      return [
        String(wallValue(scale, scaleValue(scale, scale.min))),
        String(wallValue(scale, scaleValue(scale, scale.max))),
      ];
    };
  });
  await expect(page.locator('#chart[data-ready="true"]')).toBeVisible();
  await expect(page.getByTestId('sonar-legend-item')).toHaveCount(2);
}

/** Push one Python view-controller action into the chart. */
async function act(page: Page, action: ViewAction): Promise<void> {
  await page.evaluate(
    value => window.sonarView.model.viewAction(value),
    action
  );
}

/** The newest settled VIEW_CHANGE payload the chart reported. */
async function lastChange(page: Page): Promise<Record<string, unknown>> {
  return page.evaluate(
    () => window.sonarView.model.viewChanges.at(-1) as Record<string, unknown>
  );
}

test('view actions drive range, visibility, search and reset with api-origin reports', async ({
  page,
}) => {
  await open(page);
  const initial = await page.evaluate(() => window.sonarX());

  await act(page, {
    action: 'range',
    revision: 1,
    axis: 'x',
    range: { min: 20, max: 40 },
  });
  await expect
    .poll(() => page.evaluate(() => window.sonarX()))
    .toEqual(['20', '40']);

  const label = (
    await page.getByTestId('sonar-legend-item').first().innerText()
  ).trim();
  await act(page, { action: 'hidden', revision: 2, labels: [label] });
  await expect(page.getByTestId('sonar-legend-item').first()).toHaveAttribute(
    'aria-pressed',
    'false'
  );
  await expect.poll(async () => (await lastChange(page))?.revision).toBe(2);
  expect(await lastChange(page)).toMatchObject({
    origin: 'api',
    state: { ranges: { x: ['20', '40'] }, hidden: [label], search: '' },
  });

  await act(page, { action: 'search', revision: 3, text: label });
  await expect(page.getByLabel('Search legend')).toHaveValue(label);

  await act(page, { action: 'reset', revision: 4 });
  await expect
    .poll(() => page.evaluate(() => window.sonarX()))
    .toEqual(initial);
});

test('user navigation reports a user-origin change after the view settles', async ({
  page,
}) => {
  await open(page);
  const box = await page.locator('#chart canvas').boundingBox();
  if (box === null) throw new Error('Missing canvas');
  await page.mouse.move(box.x + box.width * 0.4, box.y + box.height * 0.5);
  await page.mouse.wheel(0, -300);
  await expect.poll(async () => (await lastChange(page))?.origin).toBe('user');
  const reported = (await lastChange(page)).state as {
    ranges: { x: string[] };
  };
  expect(reported.ranges.x).toEqual(await page.evaluate(() => window.sonarX()));
});
