import { expect, test, type Page } from '@playwright/test';
import type { interactionScene } from './interactionScene';
import type { SceneModel } from './entry';
import type { Axis, Spec } from '../src/spec/sonar-spec';

type Scene = ReturnType<typeof interactionScene>;

declare global {
  interface Window {
    sonarLinked: Record<string, Scene>;
    sonarRange: (name: string) => Promise<readonly [string, string]>;
  }
}

/** Mount several real GPU charts on one page so they share the page-level link bus. */
async function open(page: Page, calendar = false): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(async withCalendar => {
    const { SceneModel: Model } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as { SceneModel: typeof SceneModel };
    const { interactionScene: create } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as { interactionScene: typeof interactionScene };
    const { scaleValue } = await import('/src/render/AxisScale.ts' as string);
    const { wallValue } = await import(
      '/src/render/CalendarScale.ts' as string
    );
    document.getElementById('chart')?.remove();

    /** Give each chart its own visible host so wheel and hover reach it directly. */
    const host = (name: string): HTMLDivElement => {
      const element = document.createElement('div');
      element.id = name;
      element.style.width = '640px';
      element.style.height = '230px';
      document.body.append(element);
      return element;
    };

    /** A calendar or plain time x axis over the same production-shaped rows. */
    const timeSpec = (link: string, sessions: boolean): Spec => {
      const base = new Model({ rows: 0 }).spec;
      const time = { ...base.layers[0].channels.x, dtype: 'java.time.Instant' };
      const axis: Axis = {
        type: 'time',
        side: null,
        options: sessions ? { calendar: 'TEST' } : {},
      };
      const layer = {
        ...base.layers[0],
        mark: 'scatter',
        options: { size: 5 },
        channels: {
          ...base.layers[0].channels,
          x: time,
          ...(sessions ? { 'wall:x': { ...time, slot: 'I1' } } : {}),
        },
      };
      return {
        ...base,
        layers: [layer],
        options: { legend: false, hover: true, link },
        panes: [{ ...base.panes[0], axes: { ...base.panes[0].axes, x: axis } }],
      };
    };

    if (withCalendar) {
      const day = (value: string): bigint =>
        BigInt(Date.parse(value)) * BigInt(1_000_000);
      const duration = BigInt('23400000000000');
      const calendarSessions = [
        '2024-03-08T14:30:00Z',
        '2024-03-11T13:30:00Z',
        '2024-03-12T13:30:00Z',
      ].map(
        (value, i) =>
          [
            String(day(value)),
            String(day(value) + duration),
            String(BigInt(i) * duration),
          ] as const
      );
      const shared = {
        rows: 26,
        groups: 1,
        origin: '1',
        integerStep: '1800000000000',
      };
      window.sonarLinked = {
        a: create(
          { ...shared, spec: timeSpec('t', true), calendarSessions },
          undefined,
          undefined,
          host('a')
        ),
        b: create(
          { ...shared, spec: timeSpec('t', false) },
          undefined,
          undefined,
          host('b')
        ),
      };
    } else {
      const chart = (link?: string) => ({
        rows: 100,
        groups: 2,
        point: true,
        byValues: true,
        chart: { legend: 'right', ...(link === undefined ? {} : { link }) },
      });
      window.sonarLinked = {
        a: create(chart('a'), undefined, undefined, host('a')),
        b: create(chart('a'), undefined, undefined, host('b')),
        c: create(chart(), undefined, undefined, host('c')),
      };
    }

    /** The visible x range in public wall-clock units, as exact strings. */
    window.sonarRange = async name => {
      const axis = window.sonarLinked[name].state.chrome?.axes.find(
        value => value.dimension === 'x'
      );
      if (axis === undefined) throw new Error('Chart not ready');
      const { scale } = axis;
      return [
        String(wallValue(scale, scaleValue(scale, scale.min))),
        String(wallValue(scale, scaleValue(scale, scale.max))),
      ] as const;
    };
  }, calendar);
  for (const name of calendar ? ['a', 'b'] : ['a', 'b', 'c']) {
    await expect(page.locator(`#${name}[data-ready="true"]`)).toBeVisible();
    if (!calendar) {
      await expect(
        page.locator(`#${name} [data-testid="sonar-legend-item"]`)
      ).toHaveCount(2);
    }
  }
}

/** Wheel-zoom in the middle of one chart's plot area. */
async function zoom(page: Page, name: string): Promise<void> {
  const box = await page.locator(`#${name} canvas`).boundingBox();
  if (box === null) throw new Error('Missing canvas');
  await page.mouse.move(box.x + box.width * 0.4, box.y + box.height * 0.5);
  await page.mouse.wheel(0, -300);
}

test('linked charts zoom together while an unlinked chart keeps its own range', async ({
  page,
}) => {
  await open(page);
  const c = await page.evaluate(() => window.sonarRange('c'));
  const before = await page.evaluate(() => window.sonarRange('a'));
  await zoom(page, 'a');
  await expect
    .poll(() => page.evaluate(() => window.sonarRange('a')))
    .not.toEqual(before);
  const zoomed = await page.evaluate(() => window.sonarRange('a'));
  await expect
    .poll(() => page.evaluate(() => window.sonarRange('b')))
    .toEqual(zoomed);
  expect(await page.evaluate(() => window.sonarRange('c'))).toEqual(c);

  // Zooming the follower makes it the leader; the original chart now mirrors it.
  await zoom(page, 'b');
  await expect
    .poll(() => page.evaluate(() => window.sonarRange('b')))
    .not.toEqual(zoomed);
  const second = await page.evaluate(() => window.sonarRange('b'));
  await expect
    .poll(() => page.evaluate(() => window.sonarRange('a')))
    .toEqual(second);
  await page.waitForTimeout(300);
  expect(await page.evaluate(() => window.sonarRange('a'))).toEqual(second);

  await page.locator('#a canvas').dblclick();
  await expect
    .poll(() => page.evaluate(() => window.sonarRange('b')))
    .toEqual(before);
});

test('hover mirrors a crosshair and highlights the same group only in linked charts', async ({
  page,
}) => {
  await open(page);
  // Re-aim each attempt: legend and label measurement can shift the plot area.
  await expect(async () => {
    const [x, y] = await page.evaluate(() => {
      const [px, py] = window.sonarLinked.a.point(10);
      const rect = document.getElementById('a')?.getBoundingClientRect();
      return [px + (rect?.left ?? 0), py + (rect?.top ?? 0)];
    });
    await page.mouse.move(x, y);
    await expect
      .poll(
        () =>
          page.evaluate(
            () => window.sonarLinked.a.state.interaction?.hits.length
          ),
        { timeout: 500 }
      )
      .toBeGreaterThan(0);
  }).toPass();
  await expect(
    page.locator('#b [data-testid="sonar-linked-crosshair"]')
  ).toHaveCount(1);
  await expect(
    page.locator('#a [data-testid="sonar-linked-crosshair"]')
  ).toHaveCount(0);
  await expect(
    page.locator('#c [data-testid="sonar-linked-crosshair"]')
  ).toHaveCount(0);
  const group = await page.evaluate(
    () => window.sonarLinked.a.state.interaction?.hits[0]?.group
  );
  const highlighted = await page.evaluate(
    () =>
      window.sonarLinked.b.state.interaction?.items
        .filter(
          item =>
            (
              Reflect.get(
                Reflect.get(window.sonarLinked.b.controller, 'renderer'),
                'highlighted'
              ) as ReadonlySet<string> | undefined
            )?.has(item.id)
        )
        .map(item => item.group)
  );
  expect(group).toEqual({ Sym: 'G0' });
  expect(highlighted).toEqual([group]);

  await page.mouse.move(5, 700);
  await expect(
    page.locator('#b [data-testid="sonar-linked-crosshair"]')
  ).toHaveCount(0);
});

test('calendar and plain time axes linked on x agree on the wall-clock range', async ({
  page,
}) => {
  await open(page, true);
  await zoom(page, 'a');
  const zoomed = await page.evaluate(() => window.sonarRange('a'));
  await expect
    .poll(() => page.evaluate(() => window.sonarRange('b')))
    .toEqual(zoomed);
  // The plain follower only mirrors; it must not publish the range back.
  await page.waitForTimeout(300);
  expect(await page.evaluate(() => window.sonarRange('a'))).toEqual(zoomed);
});
