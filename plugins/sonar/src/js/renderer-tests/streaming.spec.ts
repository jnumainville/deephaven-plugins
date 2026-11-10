import { expect, test, type Page } from '@playwright/test';
import type { interactionScene } from './interactionScene';
import type { SceneModel } from './entry';
import type { Spec } from '../src/spec/sonar-spec';
import type { ViewState } from '../src/chart/ViewState';

declare global {
  interface Window {
    sonarStreaming: ReturnType<typeof interactionScene>;
  }
}

/** Mount exact time axes with production controls, transport-shaped rolling rows and optional saved views. */
async function open(
  page: Page,
  shared = false,
  saved?: ViewState,
  ranges: 'all' | 'window' | 'none' = 'all',
  fitY = false
): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(
    async ({ two, state, rangeButtons, fit }) => {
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
      const original = new Model({ rows: 0, origin: '1700000000000000001' })
        .spec;
      const options = {
        follow: true,
        fit_y_on_window: fit,
        window: 'PT20S',
        window_span: '20000000000',
        ...(rangeButtons === 'none'
          ? {}
          : {
              range_buttons:
                rangeButtons === 'all'
                  ? ['PT10S', 'PT20S', 'all']
                  : ['PT10S', 'PT20S'],
              range_spans:
                rangeButtons === 'all'
                  ? ['10000000000', '20000000000', 'all']
                  : ['10000000000', '20000000000'],
            }),
      };
      const spec: Spec = {
        ...original,
        options: {
          legend: false,
          toolbar: true,
          hover: false,
          context_menu: false,
        },
        layers: [
          { ...original.layers[0], options: { events: ['on_relayout'] } },
          ...(two ? [{ ...original.layers[0], id: 1 }] : []),
        ],
        layout: two
          ? {
              kind: 'vstack',
              pane: null,
              weights: [],
              share_x: true,
              share_y: false,
              children: ['p0', 'p1'].map(pane => ({
                kind: 'pane',
                pane,
                children: [],
                weights: [],
                share_x: false,
                share_y: false,
              })),
            }
          : original.layout,
        panes: (two ? [0, 1] : [0]).map(id => ({
          ...original.panes[0],
          id: `p${id}`,
          layers: [id],
          axes: {
            ...original.panes[0].axes,
            x: { type: 'time', side: null, options },
          },
        })),
      };
      window.sonarStreaming = create(
        {
          spec,
          rows: 100,
          groups: 1,
          rolling: true,
          origin: '1700000000000000001',
          integerStep: '1000000000',
        },
        state
      );
    },
    { two: shared, state: saved, rangeButtons: ranges, fit: fitY }
  );
  await expect(page.getByTestId('toolbar-follow')).toBeVisible();
  await page.evaluate(() =>
    window.sonarStreaming.controller.png().then(() => undefined)
  );
}

test('range selection preserves y by default and optionally fits visible endpoints', async ({
  page,
}) => {
  for (const fit of [false, true]) {
    await open(page, false, undefined, 'all', fit);
    const before = await page.evaluate(
      () =>
        window.sonarStreaming.state.chrome?.axes.find(a => a.dimension === 'y')
          ?.scale
    );
    await page
      .getByTestId('toolbar-range')
      .filter({ hasText: /^10s$/ })
      .click();
    await page.evaluate(() =>
      window.sonarStreaming.controller.png().then(() => undefined)
    );
    const after = await page.evaluate(
      () =>
        window.sonarStreaming.state.chrome?.axes.find(a => a.dimension === 'y')
          ?.scale
    );
    if (fit) {
      expect(after).not.toEqual(before);
      expect(after!.max - after!.min).toBeLessThan(before!.max - before!.min);
    } else expect(after).toEqual(before);
    await page.evaluate(() => window.sonarStreaming.close());
  }
});

/** Read actual displayed exact endpoints, independent of rounded tick labels. */
async function range(page: Page): Promise<string[]> {
  return page.evaluate(() => {
    const axis = window.sonarStreaming.state.chrome?.axes.find(
      value => value.dimension === 'x'
    );
    if (axis === undefined || typeof axis.scale.origin !== 'bigint') {
      throw new Error('Missing time axis');
    }
    const { origin, min, max } = axis.scale;
    return [min, max].map(value => String(origin + BigInt(Math.round(value))));
  });
}

test('follow tracks rolling rows; pan pauses only the view; resume catches up without resetting other axes', async ({
  page,
}) => {
  await open(page);
  const before = await range(page);
  expect(BigInt(before[1]) - BigInt(before[0])).toBe(BigInt('20000000000'));
  await page.evaluate(() => window.sonarStreaming.model.roll(10));
  await expect
    .poll(() => range(page).then(values => values[1]))
    .toBe(String(BigInt(before[1]) + BigInt('10000000000')));
  const point = await page.evaluate(() => window.sonarStreaming.point(90));
  await page.mouse.move(...point);
  await page.mouse.down();
  await page.mouse.move(point[0] - 50, point[1] + 10, { steps: 4 });
  await page.mouse.up();
  await expect(
    page.getByRole('button', { name: 'Resume following x' })
  ).toBeVisible();
  await page.evaluate(() =>
    window.sonarStreaming.controller.png().then(() => undefined)
  );
  const paused = await range(page);
  await page.evaluate(() => window.sonarStreaming.model.roll(10));
  await page.evaluate(() =>
    window.sonarStreaming.controller.png().then(() => undefined)
  );
  expect(await range(page)).toEqual(paused);
  const y = await page.evaluate(
    () =>
      window.sonarStreaming.state.chrome?.axes.find(a => a.dimension === 'y')
        ?.scale
  );
  await page.getByRole('button', { name: 'Resume following x' }).click();
  await expect
    .poll(() => range(page).then(values => values[1]))
    .toBe(String(BigInt(before[1]) + BigInt('20000000000')));
  expect(
    await page.evaluate(
      () =>
        window.sonarStreaming.state.chrome?.axes.find(a => a.dimension === 'y')
          ?.scale
    )
  ).toEqual(y);
  await expect
    .poll(() => page.evaluate(() => window.sonarStreaming.messages))
    .toContainEqual(
      expect.objectContaining({
        name: 'on_relayout',
        payload: expect.objectContaining({
          follow: true,
          following: { x: true, y: false },
        }),
      })
    );
  expect(await page.evaluate(() => window.sonarStreaming.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.sonarStreaming.close());
});

test('pause/range controls persist exact selected windows and all fits only available rows', async ({
  page,
}) => {
  await open(page);
  await page.getByRole('button', { name: 'x: PT10S', exact: true }).click();
  await expect
    .poll(() =>
      range(page).then(values => String(BigInt(values[1]) - BigInt(values[0])))
    )
    .toBe('10000000000');
  await page.getByRole('button', { name: 'Pause following x' }).click();
  const paused = await range(page);
  const saved = await page.evaluate(() => window.sonarStreaming.state.view);
  expect(saved?.streaming?.x.window).toBe('10000000000');
  await page.evaluate(() => window.sonarStreaming.close());
  await open(page, false, saved);
  await expect(
    page.getByRole('button', { name: 'Resume following x' })
  ).toBeVisible();
  expect(await range(page)).toEqual(paused);
  await page.getByRole('button', { name: 'x: all', exact: true }).click();
  await expect
    .poll(() =>
      range(page).then(values => Number(BigInt(values[1]) - BigInt(values[0])))
    )
    .toBeGreaterThan(99_000_000_000);
  await page.screenshot({
    path: test.info().outputPath('streaming-tools.png'),
  });
  expect(await page.evaluate(() => window.sonarStreaming.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.sonarStreaming.close());
});

test('shared axes have one streaming control and follow/pause together', async ({
  page,
}) => {
  await open(page, true);
  await expect(page.getByTestId('toolbar-follow')).toHaveCount(1);
  await page.getByRole('button', { name: 'Pause following x' }).click();
  await page.evaluate(() => window.sonarStreaming.model.roll(10));
  await page.evaluate(() =>
    window.sonarStreaming.controller.png().then(() => undefined)
  );
  const values = await page.evaluate(
    () =>
      window.sonarStreaming.state.chrome?.axes
        .filter(a => a.dimension === 'x')
        .map(a => a.scale)
  );
  expect(values).toHaveLength(2);
  expect(values?.[0]).toEqual(values?.[1]);
  await page.getByRole('button', { name: 'Resume following x' }).click();
  await expect
    .poll(() =>
      page.evaluate(() => {
        const scales = window.sonarStreaming.state.chrome?.axes
          .filter(a => a.dimension === 'x')
          .map(a => String(a.scale.origin));
        return new Set(scales).size;
      })
    )
    .toBe(1);
  expect(await page.evaluate(() => window.sonarStreaming.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.sonarStreaming.close());
});

for (const ranges of ['none', 'window', 'all'] as const) {
  test(`window always offers exactly one all-data button with ${ranges} range choices`, async ({
    page,
  }) => {
    await open(page, false, undefined, ranges);
    const all = page.getByRole('button', { name: 'x: all', exact: true });
    await expect(all).toHaveCount(1);
    const group = page.getByTestId('streaming-axis');
    await expect(group).toHaveCSS('border-left-width', '1px');
    await expect(group).toHaveCSS('border-right-width', '1px');
    await all.click();
    await expect
      .poll(() =>
        range(page).then(values =>
          Number(BigInt(values[1]) - BigInt(values[0]))
        )
      )
      .toBeGreaterThan(99_000_000_000);
    await expect(all).toHaveAttribute('aria-pressed', 'true');
    await page.getByTestId('toolbar-reset').click();
    await expect
      .poll(() =>
        range(page).then(values =>
          String(BigInt(values[1]) - BigInt(values[0]))
        )
      )
      .toBe('20000000000');
    if (ranges === 'none') {
      await page.screenshot({
        path: test.info().outputPath('streaming-window-all.png'),
      });
    }
    expect(
      await page.evaluate(() => window.sonarStreaming.state.errors)
    ).toEqual([]);
    await page.evaluate(() => window.sonarStreaming.close());
  });
}
