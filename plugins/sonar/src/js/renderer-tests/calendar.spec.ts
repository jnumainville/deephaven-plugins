import { expect, test, type Page } from '@playwright/test';
import type { interactionScene } from './interactionScene';
import type { SceneModel } from './entry';
import type { Spec, Axis } from '../src/spec/sonar-spec';

declare global {
  interface Window {
    sonarCalendar: ReturnType<typeof interactionScene>;
  }
}

/** Mount real GPU marks in business coordinates and a finite core-shaped session dictionary. */
async function open(
  page: Page,
  orientation: 'x' | 'y' = 'x',
  shared = false
): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(
    async ({ dimension, share }) => {
      const { SceneModel: Model } = (await import(
        '/renderer-tests/entry.ts' as string
      )) as { SceneModel: typeof SceneModel };
      const { interactionScene: create } = (await import(
        '/renderer-tests/interactionScene.tsx' as string
      )) as { interactionScene: typeof interactionScene };
      const base = new Model({ rows: 0 }).spec;
      const time = { ...base.layers[0].channels.x, dtype: 'java.time.Instant' };
      const axis = {
        type: 'time' as const,
        side: dimension === 'x' ? ('top' as const) : ('right' as const),
        options: {
          calendar: 'TEST',
          session_shading: true,
          follow: true,
          range_buttons: ['PT1H', 'all'],
          range_spans: ['3600000000000', 'all'],
        },
      };
      const layers = (share ? [0, 1] : [0]).map(id => ({
        ...base.layers[0],
        id,
        mark: 'scatter',
        x_axis: dimension === 'x' ? 'trading' : 'x',
        y_axis: dimension === 'y' ? 'trading' : 'y',
        options: { events: ['on_click', 'on_select', 'on_relayout'], size: 5 },
        channels: {
          x: dimension === 'x' ? time : base.layers[0].channels.y,
          y: dimension === 'y' ? time : base.layers[0].channels.y,
          [`wall:${dimension}`]: { ...time, slot: 'I1' },
        },
      }));
      const axes: Record<string, Axis> =
        dimension === 'x'
          ? { trading: axis, y: base.panes[0].axes.y }
          : { trading: axis, x: { type: 'linear', side: null, options: {} } };
      const spec: Spec = {
        ...base,
        layers,
        options: { toolbar: true, legend: false, hover: true },
        panes: layers.map(layer => ({
          ...base.panes[0],
          id: `p${layer.id}`,
          layers: [layer.id],
          axes,
        })),
        layout: share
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
          : base.layout,
      };
      const day = (value: string): bigint =>
        BigInt(Date.parse(value)) * BigInt(1_000_000);
      const duration = BigInt('23400000000000');
      const starts = [
        '2024-03-08T14:30:00Z',
        '2024-03-11T13:30:00Z',
        '2024-03-12T13:30:00Z',
      ];
      const calendarSessions = starts.map(
        (value, i) =>
          [
            String(day(value)),
            String(day(value) + duration),
            String(BigInt(i) * duration),
          ] as const
      );
      window.sonarCalendar = create(
        {
          spec,
          rows: 26,
          groups: 1,
          rolling: true,
          origin: '1',
          integerStep: '1800000000000',
          calendarSessions,
        },
        undefined,
        (_axis, value) => {
          if (typeof value !== 'bigint') return value.toFixed(2);
          return new Date(Number(value / BigInt(1_000_000)))
            .toISOString()
            .slice(5, 16);
        }
      );
    },
    { dimension: orientation, share: shared }
  );
  await expect(page.getByTestId('toolbar-follow')).toBeVisible();
  await page.evaluate(() =>
    window.sonarCalendar.controller.png().then(() => undefined)
  );
}

test('weekend/DST gaps disappear while ticks, exact click values and PNG retain wall time and session shading', async ({
  page,
}) => {
  await open(page);
  const points = await page.evaluate(() =>
    [11, 12, 13].map(slot => window.sonarCalendar.point(slot))
  );
  expect(points[2][0] - points[1][0]).toBeCloseTo(
    points[1][0] - points[0][0],
    5
  );
  const labels = await page.locator('.sonar-axes text').allTextContents();
  expect(labels.some(label => label.includes('03-08'))).toBe(true);
  expect(labels.some(label => label.includes('03-11'))).toBe(true);
  expect(
    labels.some(label => label.includes('03-09') || label.includes('03-10'))
  ).toBe(false);
  await expect(page.getByTestId('sonar-session-band')).toHaveCount(3);
  await page.mouse.click(...points[2]);
  await expect(page.locator('.sonar-crosshair')).toContainText('03-');
  await expect
    .poll(() => page.evaluate(() => window.sonarCalendar.messages))
    .toContainEqual(
      expect.objectContaining({
        name: 'on_click',
        payload: expect.objectContaining({
          values: expect.objectContaining({ x: '1710163800000000001' }),
        }),
      })
    );
  const png = await page.evaluate(async () => {
    const blob = await window.sonarCalendar.controller.png();
    const image = await createImageBitmap(blob);
    const output = document.createElement('canvas');
    output.width = image.width;
    output.height = image.height;
    const context = output.getContext('2d');
    if (context === null) throw new Error('Missing export context');
    context.drawImage(image, 0, 0);
    const pixels = context.getImageData(0, 0, image.width, image.height).data;
    return {
      width: image.width,
      shaded: Array.from(pixels).some(value => value > 220 && value < 250),
    };
  });
  expect(png.width).toBe(800);
  expect(png.shaded).toBe(true);
  await page.screenshot({
    path: test.info().outputPath('calendar-sessions.png'),
  });
  await page.getByTestId('toolbar-select').click();
  await page.mouse.move(
    points[0][0] - 5,
    Math.min(points[0][1], points[2][1]) - 5
  );
  await page.mouse.down();
  await page.mouse.move(
    points[2][0] + 5,
    Math.max(points[0][1], points[2][1]) + 5
  );
  await page.mouse.up();
  await expect
    .poll(() => page.evaluate(() => window.sonarCalendar.messages))
    .toContainEqual(
      expect.objectContaining({
        name: 'on_select',
        payload: expect.objectContaining({
          ranges: expect.objectContaining({
            trading: [
              expect.stringMatching(/^17\d{17}$/),
              expect.stringMatching(/^17\d{17}$/),
            ],
          }),
        }),
      })
    );
  expect(await page.evaluate(() => window.sonarCalendar.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.sonarCalendar.close());
});

for (const orientation of ['x', 'y'] as const) {
  test(`named ${orientation} calendar follows business windows across session seams and emits wall ranges`, async ({
    page,
  }) => {
    await open(page, orientation);
    await page
      .getByRole('button', { name: 'trading: PT1H', exact: true })
      .click();
    await expect(
      page.getByRole('button', { name: 'trading: PT1H', exact: true })
    ).toHaveAttribute('aria-pressed', 'true');
    const before = await page.evaluate(() => {
      const axis = window.sonarCalendar.state.chrome?.axes.find(
        value => value.name === 'trading'
      );
      return {
        origin: String(axis?.scale.origin),
        min: axis?.scale.min,
        max: axis?.scale.max,
      };
    });
    expect(before.min).toBe(-3_600_000_000_000);
    await page.evaluate(() => window.sonarCalendar.model.roll(1));
    await page.evaluate(() =>
      window.sonarCalendar.controller.png().then(() => undefined)
    );
    await expect
      .poll(() =>
        page.evaluate(() =>
          String(
            window.sonarCalendar.state.chrome?.axes.find(
              value => value.name === 'trading'
            )?.scale.origin
          )
        )
      )
      .toBe(String(BigInt(before.origin) + BigInt('1800000000000')));
    await page.getByRole('button', { name: 'Pause following trading' }).click();
    const frozen = await page.evaluate(() => window.sonarCalendar.state.view);
    await page.evaluate(() => window.sonarCalendar.model.roll(1));
    await page
      .getByRole('button', { name: 'Resume following trading' })
      .click();
    await expect
      .poll(() => page.evaluate(() => window.sonarCalendar.messages))
      .toContainEqual(
        expect.objectContaining({
          name: 'on_relayout',
          payload: expect.objectContaining({
            axes: expect.objectContaining({
              trading: expect.arrayContaining(['1710252000000000001']),
            }),
          }),
        })
      );
    expect(frozen?.axes.trading).toBeDefined();
    expect(
      await page.evaluate(() => window.sonarCalendar.state.errors)
    ).toEqual([]);
    await page.evaluate(() => window.sonarCalendar.close());
  });
}

test('shared calendar panes use a single control and aligned session boundaries', async ({
  page,
}) => {
  await open(page, 'x', true);
  await expect(page.getByTestId('toolbar-follow')).toHaveCount(1);
  const sessions = await page.evaluate(
    () =>
      window.sonarCalendar.state.chrome?.axes
        .filter(axis => axis.dimension === 'x')
        .map(axis => axis.sessions)
  );
  expect(sessions).toHaveLength(2);
  expect(sessions?.[0]).toEqual(sessions?.[1]);
  expect(await page.evaluate(() => window.sonarCalendar.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.sonarCalendar.close());
});
