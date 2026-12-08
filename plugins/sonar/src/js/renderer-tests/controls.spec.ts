import { expect, test, type Page } from '@playwright/test';
import { writeFile } from 'node:fs/promises';
import type * as Scene from './interactionScene';
import type { SceneOptions } from './entry';
import type { ColumnData } from '../src/transport/DeltaSource';

declare global {
  interface Window {
    sonarInteractions: ReturnType<typeof Scene.interactionScene>;
  }
}

/** Mount real controls and GPU rendering with registered view callbacks. */
async function open(
  page: Page,
  chart: SceneOptions['chart'] = {}
): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(async serialized => {
    const options: SceneOptions['chart'] = JSON.parse(serialized);
    const { interactionScene } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as typeof Scene;
    window.sonarInteractions = interactionScene({
      rows: 100,
      groups: 2,
      point: true,
      profiling: true,
      chart: {
        toolbar: true,
        events: ['on_select', 'on_deselect', 'on_relayout', 'on_double_click'],
        ...options,
      },
    });
  }, JSON.stringify(chart));
  await expect(page.getByTestId('toolbar-reset')).toBeVisible();
  await expect(page.getByTestId('sonar-legend-item')).toHaveCount(2);
  await expect
    .poll(() =>
      page.evaluate(() => window.sonarInteractions.state.chrome?.viewport.y)
    )
    .toBeGreaterThanOrEqual(48);
}

/** Sample a point from the same-task WebGPU export, including production compositing. */
async function ink(page: Page, slot: number): Promise<number> {
  return page.evaluate(async index => {
    const scene = window.sonarInteractions;
    const blob = await scene.controller.png();
    const bitmap = await createImageBitmap(blob);
    const canvas = document.createElement('canvas');
    canvas.width = bitmap.width;
    canvas.height = bitmap.height;
    const context = canvas.getContext('2d');
    if (context === null) throw new Error('Missing readback context');
    context.fillStyle = '#fff';
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.drawImage(bitmap, 0, 0);
    bitmap.close();
    const [x, y] = scene.point(index);
    const pixel = context.getImageData(
      Math.round(x * devicePixelRatio),
      Math.round(y * devicePixelRatio),
      1,
      1
    ).data;
    return 765 - pixel[0] - pixel[1] - pixel[2];
  }, slot);
}

test('box selection dims other rows, drops removed identities and Escape clears selection', async ({
  page,
}) => {
  await open(page);
  const original = await ink(page, 71);
  expect(original).toBeGreaterThan(100);
  await page.getByTestId('toolbar-select').click();
  const [x, y] = await page.evaluate(() => window.sonarInteractions.point(10));
  await page.mouse.move(x - 6, y - 6);
  await page.mouse.down();
  await page.mouse.move(x + 6, y + 6, { steps: 4 });
  await page.mouse.up();
  await expect
    .poll(() =>
      page.evaluate(() =>
        window.sonarInteractions.messages.some(
          message => (message as { name?: string }).name === 'on_select'
        )
      )
    )
    .toBe(true);
  expect(
    await page.evaluate(() => window.sonarInteractions.state.errors)
  ).toEqual([]);
  expect((await ink(page, 71)) / original).toBeCloseTo(0.3, 1);
  await page.evaluate(() => window.sonarInteractions.model.append(10));
  const appendedDim = await ink(page, 105);
  await page.evaluate(() => window.sonarInteractions.model.roll(20));
  expect((await ink(page, 71)) / original).toBeCloseTo(0.3, 1);
  const recycledDim = await ink(page, 10);
  const rolledDim = await ink(page, 71);
  await page.keyboard.press('Escape');
  expect((await ink(page, 105)) / appendedDim).toBeGreaterThan(2);
  expect(await ink(page, 10)).toBeGreaterThan(recycledDim * 2);
  expect((await ink(page, 71)) / rolledDim).toBeGreaterThan(2);
  await page.getByTestId('toolbar-select').click();
  const [nextX, nextY] = await page.evaluate(() =>
    window.sonarInteractions.point(71)
  );
  await page.mouse.move(nextX - 6, nextY - 6);
  await page.mouse.down();
  await page.mouse.move(nextX + 6, nextY + 6);
  await page.mouse.up();
  await page.getByTestId('toolbar-clear').click();
  await page.evaluate(() => window.sonarInteractions.model.roll(20));
  expect(await ink(page, 71)).toBeGreaterThan(100);
  expect(
    await page.evaluate(() => window.sonarInteractions.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('toolbar icons occupy their own lane above the plot and top legend', async ({
  page,
}) => {
  await open(page, { legend: 'top' });
  await expect
    .poll(() =>
      page.evaluate(() => {
        const toolbar = document
          .querySelector('.sonar-toolbar')
          ?.getBoundingClientRect();
        const legend = document
          .querySelector('.sonar-legend')
          ?.getBoundingClientRect();
        const { chrome } = window.sonarInteractions.state;
        return (
          toolbar !== undefined &&
          legend !== undefined &&
          chrome !== undefined &&
          toolbar.bottom <= legend.top &&
          toolbar.bottom <= chrome.viewport.y
        );
      })
    )
    .toBe(true);
  const buttons = page.getByRole('toolbar').getByRole('button');
  await expect(buttons).toHaveCount(7);
  expect(
    await buttons.evaluateAll(elements =>
      elements.map(element => element.getAttribute('data-testid'))
    )
  ).toEqual([
    'toolbar-pan',
    'toolbar-zoom',
    'toolbar-select',
    'toolbar-clear',
    'toolbar-reset',
    'toolbar-png',
    'toolbar-fullscreen',
  ]);
  expect(
    await buttons.evaluateAll(elements =>
      elements.every(
        element =>
          element.querySelector('svg') !== null &&
          element.textContent?.trim() === '' &&
          element.getAttribute('aria-label') !== null
      )
    )
  ).toBe(true);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('explicit data-anchored unified hover does not intercept the pointer', async ({
  page,
}) => {
  await open(page, { hover: 'x_unified', hover_anchor: 'data' });
  const [x, y] = await page.evaluate(() => window.sonarInteractions.point(10));
  await page.mouse.move(x, y);
  const tooltip = page.getByRole('tooltip');
  await expect(tooltip).toBeVisible();
  await expect(tooltip).toHaveCSS('pointer-events', 'none');
  const before = await tooltip.boundingBox();
  if (before === null) throw new Error('Missing tooltip bounds');
  await page.mouse.move(x, y + 20);
  await expect
    .poll(() =>
      page.evaluate(
        () => window.sonarInteractions.state.interaction?.pointer?.y
      )
    )
    .toBeCloseTo(y + 20, 0);
  expect((await tooltip.boundingBox())?.y).toBe(before.y);
  expect(
    await page.evaluate(() => window.sonarInteractions.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('PNG keeps both lines of top legend labels without vertical clipping', async ({
  page,
}, testInfo) => {
  await open(page, { legend: 'top' });
  const result = await page.evaluate(async () => {
    const host = document.querySelector<HTMLDivElement>('#chart')!;
    const button = host.querySelector<HTMLButtonElement>(
      '.sonar-legend-items > button'
    )!;
    const label = button.querySelector<HTMLElement>('.sonar-legend-label')!;
    button.title = 'Orbit A';
    label.style.color = 'rgb(255, 0, 0)';
    label.style.width = '34px';
    label.style.maxWidth = '34px';
    label.replaceChildren();
    for (const text of ['Orbit', 'A']) {
      const line = document.createElement('span');
      line.className = 'sonar-legend-label-line';
      line.textContent = text;
      label.append(line);
    }
    const draws: Array<{ text: string; x: number; y: number; font: string }> =
      [];
    const original = CanvasRenderingContext2D.prototype.fillText;
    CanvasRenderingContext2D.prototype.fillText = function (
      text,
      x,
      y,
      maxWidth
    ) {
      if (this.fillStyle === '#ff0000') {
        draws.push({ text, x, y, font: this.font });
      }
      if (maxWidth === undefined) original.call(this, text, x, y);
      else original.call(this, text, x, y, maxWidth);
    };
    let blob: Blob;
    try {
      blob = await window.sonarInteractions.controller.png();
    } finally {
      CanvasRenderingContext2D.prototype.fillText = original;
    }
    const bitmap = await createImageBitmap(blob);
    const actual = document.createElement('canvas');
    const reference = document.createElement('canvas');
    actual.width = bitmap.width;
    actual.height = bitmap.height;
    reference.width = bitmap.width;
    reference.height = bitmap.height;
    const context = actual.getContext('2d')!;
    context.drawImage(bitmap, 0, 0);
    bitmap.close();
    const expected = reference.getContext('2d')!;
    expected.scale(devicePixelRatio, devicePixelRatio);
    expected.textBaseline = 'top';
    expected.fillStyle = 'red';
    for (const draw of draws) {
      expected.font = draw.font;
      expected.fillText(draw.text, draw.x, draw.y);
    }
    const pixels = context.getImageData(0, 0, actual.width, actual.height).data;
    const mask = expected.getImageData(
      0,
      0,
      reference.width,
      reference.height
    ).data;
    let coverage = 0;
    let expectedCoverage = 0;
    for (let i = 0; i < pixels.length; i += 4) {
      if (mask[i + 3] > 0) {
        expectedCoverage += mask[i + 3];
        coverage += Math.min(
          mask[i + 3],
          Math.max(0, pixels[i] - Math.max(pixels[i + 1], pixels[i + 2]))
        );
      }
    }
    return {
      text: draws.map(draw => draw.text).join(' '),
      coverage: coverage / expectedCoverage,
      png: await new Promise<string>(resolve => {
        const reader = new FileReader();
        reader.onload = () => resolve(String(reader.result));
        reader.readAsDataURL(blob);
      }),
    };
  });
  await testInfo.attach('top-legend-export', {
    body: Buffer.from(result.png.split(',')[1], 'base64'),
    contentType: 'image/png',
  });
  await writeFile(
    testInfo.outputPath('top-legend-export.png'),
    Buffer.from(result.png.split(',')[1], 'base64')
  );
  expect(result.text).toBe('Orbit A');
  expect(result.coverage).toBeGreaterThan(0.95);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('PNG legend wraps full labels without painting into statistics', async ({
  page,
}) => {
  await open(page, { legend_stats: ['count', 'sum'] });
  await page.evaluate(() => {
    const { model } = window.sonarInteractions;
    model.keys.apply({
      type: 'snapshot',
      rows: {
        rowKeys: Float64Array.of(0, 1),
        columns: new Map<string, ColumnData>([
          ['Kind', Int32Array.of(0, 0)],
          ['Layer', Int32Array.of(0, 0)],
          ['Axis', ['', '']],
          ['Id', BigInt64Array.of(BigInt(1), BigInt(2))],
          ['Key', ['group:0', 'group:1']],
          [
            'Label',
            [
              'Strategy 0 - Global systematic portfolio with a very long descriptive name',
              'Strategy 1 - Global systematic portfolio with a very long descriptive name',
            ],
          ],
          ['Order', BigInt64Array.of(BigInt(0), BigInt(1))],
          ['Stat_count', ['321', '321']],
          ['Stat_sum', ['10435.50', '576435.50']],
        ]),
      },
    });
    model.tick(0);
  });
  await expect(page.locator('.sonar-legend-stat-value')).toHaveCount(4);
  await expect
    .poll(() =>
      page.evaluate(() => {
        const host = document.getElementById('chart');
        const legend = document
          .querySelector('.sonar-legend')
          ?.getBoundingClientRect();
        const viewport = window.sonarInteractions.state.chrome?.viewport;
        if (host === null || legend === undefined || viewport === undefined) {
          throw new Error('Missing measured legend');
        }
        return (
          host.clientWidth -
          viewport.x -
          viewport.width -
          Math.ceil(legend.width) -
          20
        );
      })
    )
    .toBe(0);
  const result = await page.evaluate(async () => {
    const { controller } = window.sonarInteractions;
    const label = document.querySelector<HTMLElement>('.sonar-legend-label');
    const legend = document.querySelector('.sonar-legend');
    const button = label?.closest<HTMLButtonElement>('button');
    const statistic = document.querySelector<HTMLElement>(
      '.sonar-legend-stat-value'
    );
    const host = document.getElementById('chart');
    if (
      label === null ||
      legend === null ||
      button === null ||
      statistic === null ||
      host === null
    ) {
      throw new Error('Missing legend');
    }
    const swatch = button.querySelector<HTMLElement>('.sonar-legend-swatch');
    if (swatch === null) throw new Error('Missing legend swatch');
    swatch.dataset.mark = 'scatter';
    swatch.style.backgroundImage =
      'linear-gradient(to right, rgb(255, 0, 0), rgb(0, 0, 255))';
    /** Read exported pixels and text placement for one full-label variant. */
    const render = async (
      text: string
    ): Promise<{
      pixels: number[];
      labelDraws: Array<{ text: string; x: number; y: number; right: number }>;
      height: number;
      statsLeft: number;
      swatchLeft: number[];
      swatchRight: number[];
    }> => {
      button.title = text;
      const bounds = host.getBoundingClientRect();
      const labelX = label.getBoundingClientRect().left - bounds.left;
      const labelDraws: Array<{
        text: string;
        x: number;
        y: number;
        right: number;
      }> = [];
      const originalFillText = CanvasRenderingContext2D.prototype.fillText;
      CanvasRenderingContext2D.prototype.fillText = function (
        drawnText,
        x,
        y,
        maxWidth
      ) {
        if (Math.abs(x - labelX) < 1) {
          labelDraws.push({
            text: drawnText,
            x,
            y,
            right: x + this.measureText(drawnText).width,
          });
        }
        if (maxWidth === undefined) {
          originalFillText.call(this, drawnText, x, y);
        } else {
          originalFillText.call(this, drawnText, x, y, maxWidth);
        }
      };
      let blob: Blob;
      try {
        blob = await controller.png();
      } finally {
        CanvasRenderingContext2D.prototype.fillText = originalFillText;
      }
      const bitmap = await createImageBitmap(blob);
      const bitmapHeight = bitmap.height;
      const canvas = document.createElement('canvas');
      canvas.width = bitmap.width;
      canvas.height = bitmap.height;
      const context = canvas.getContext('2d');
      if (context === null) throw new Error('Missing export context');
      context.drawImage(bitmap, 0, 0);
      bitmap.close();
      const rect = legend.getBoundingClientRect();
      const pixels = [
        ...context.getImageData(
          Math.round((rect.left - bounds.left) * devicePixelRatio),
          Math.round((rect.top - bounds.top) * devicePixelRatio),
          Math.round(rect.width * devicePixelRatio),
          Math.round(rect.height * devicePixelRatio)
        ).data,
      ];
      const swatchBounds = swatch.getBoundingClientRect();
      const swatchX = swatchBounds.left - bounds.left;
      const firstLabelLine = label.querySelector<HTMLElement>(
        '.sonar-legend-label-line'
      );
      if (firstLabelLine === null || labelDraws.length === 0) {
        throw new Error('Missing exported legend label lines');
      }
      const lineHeight = parseFloat(
        getComputedStyle(firstLabelLine).lineHeight
      );
      let firstRowLineCount = 1;
      while (
        firstRowLineCount < labelDraws.length &&
        labelDraws[firstRowLineCount].y - labelDraws[firstRowLineCount - 1].y <
          lineHeight * 1.5
      ) {
        firstRowLineCount += 1;
      }
      const swatchCenterY =
        labelDraws[0].y + (firstRowLineCount * lineHeight) / 2;
      const sample = (x: number, y: number): number[] => [
        ...context.getImageData(
          Math.round(x * devicePixelRatio),
          Math.round(y * devicePixelRatio),
          1,
          1
        ).data,
      ];
      return {
        pixels,
        labelDraws,
        height: bitmapHeight,
        statsLeft: statistic.getBoundingClientRect().left - bounds.left,
        swatchLeft: sample(swatchX + 1, swatchCenterY),
        swatchRight: sample(swatchX + swatchBounds.width - 2, swatchCenterY),
      };
    };
    const prefix = 'Strategy - Global systematic portfolio '.repeat(3);
    const first = await render(`${prefix} WWWWWWWWWWWW`);
    const second = await render(`${prefix} iiiiiiiiiiii`);
    return {
      equal: first.pixels.every((value, i) => value === second.pixels[i]),
      painted: first.pixels.some((value, i) => i % 4 === 3 && value > 0),
      fullLabelPainted: first.labelDraws.some(draw =>
        draw.text.includes('WWWWWWWWWWWW')
      ),
      labelsFit: [...first.labelDraws, ...second.labelDraws].every(
        draw => draw.right <= first.statsLeft
      ),
      expanded: first.height > host.clientHeight * devicePixelRatio,
      gradient:
        first.swatchLeft[0] > first.swatchLeft[2] &&
        first.swatchRight[2] > first.swatchRight[0],
      circularSwatch: swatch.dataset.symbol === 'circle',
    };
  });
  expect(result).toEqual({
    equal: false,
    painted: true,
    fullLabelPainted: true,
    labelsFit: true,
    expanded: true,
    gradient: true,
    circularSwatch: true,
  });
  expect(
    await page.evaluate(() => window.sonarInteractions.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('axis drag changes only that axis and saved zoom, mode and hidden groups restore', async ({
  page,
}) => {
  await open(page);
  const axis = page.locator('[data-sonar-axis="x"]');
  const rect = await axis.boundingBox();
  if (rect === null) throw new Error('Missing x axis drag target');
  await page.mouse.move(rect.x + rect.width * 0.6, rect.y + rect.height / 2);
  await page.mouse.down();
  await page.mouse.move(
    rect.x + rect.width * 0.6 + 30,
    rect.y + rect.height / 2,
    { steps: 5 }
  );
  await page.mouse.up();
  await expect
    .poll(() =>
      page.evaluate(() =>
        Object.keys(window.sonarInteractions.state.view?.axes ?? {})
      )
    )
    .toEqual(['x']);
  await page.getByTestId('toolbar-zoom').click();
  await page.getByTestId('sonar-legend-item').first().press('Enter');
  await expect(page.getByTestId('sonar-legend-item').first()).toHaveAttribute(
    'aria-pressed',
    'false'
  );
  const saved = await page.evaluate(() => window.sonarInteractions.state.view);
  expect(saved?.mode).toBe('zoom');
  await page.evaluate(async () => {
    const { state, model } = window.sonarInteractions;
    const savedView = state.view;
    const { options } = model;
    window.sonarInteractions.close();
    document.getElementById('chart')?.replaceChildren();
    const { interactionScene } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as typeof Scene;
    window.sonarInteractions = interactionScene(options, savedView);
  });
  await expect(page.getByTestId('toolbar-zoom')).toHaveAttribute(
    'aria-pressed',
    'true'
  );
  await expect(page.getByTestId('sonar-legend-item').first()).toHaveAttribute(
    'aria-pressed',
    'false'
  );
  await page.getByTestId('toolbar-pan').click();
  expect(
    await page.evaluate(() => window.sonarInteractions.state.view?.axes)
  ).toEqual(saved?.axes);
  await page.getByTestId('toolbar-reset').click();
  await expect
    .poll(() => page.evaluate(() => window.sonarInteractions.state.view?.axes))
    .toEqual({});
  await expect
    .poll(() =>
      page.evaluate(() =>
        window.sonarInteractions.messages.some(
          message => (message as { name?: string }).name === 'on_relayout'
        )
      )
    )
    .toBe(true);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('PNG downloads decoded marks and axes; context menu uses the actual clicked point', async ({
  page,
}) => {
  await open(page);
  const download = page.waitForEvent('download');
  await page.getByTestId('toolbar-png').click();
  expect((await download).suggestedFilename()).toBe('sonar.png');
  expect(await ink(page, 71)).toBeGreaterThan(100);
  await page.getByTestId('toolbar-fullscreen').click();
  await expect
    .poll(() => page.evaluate(() => document.fullscreenElement?.id))
    .toBe('chart');
  await page.getByTestId('toolbar-fullscreen').click();
  await expect
    .poll(() => page.evaluate(() => document.fullscreenElement))
    .toBeNull();
  const [x, y] = await page.evaluate(() => window.sonarInteractions.point(71));
  await page.mouse.click(x, y, { button: 'right' });
  await expect(page.getByRole('menu')).toBeVisible();
  await expect(
    page.getByRole('menuitem', { name: 'Hide group' })
  ).toBeVisible();
  await page.getByRole('menuitem', { name: 'Hide group' }).click();
  await expect(page.getByTestId('sonar-legend-item').nth(1)).toHaveAttribute(
    'aria-pressed',
    'false'
  );
  expect(
    await page.evaluate(() => window.sonarInteractions.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarInteractions.close());
});

const cadenceCases: {
  chart: NonNullable<SceneOptions['chart']>;
  limit: number;
  label: string;
}[] = [
  {
    chart: { max_fps: 10 },
    limit: 11,
    label: 'max_fps=10 caps rapid tick redraws',
  },
  {
    chart: { render_on: 'interval:250ms' },
    limit: 5,
    label: 'interval:250ms coalesces rapid ticking updates',
  },
];
for (const cadence of cadenceCases) {
  test(cadence.label, async ({ page }) => {
    await open(page, { ...cadence.chart, hover: false });
    await expect
      .poll(
        () =>
          page.evaluate(
            () =>
              window.sonarInteractions.model.performance.snapshot()
                .completed_frames
          ),
        { timeout: 15000 }
      )
      .toBeGreaterThan(0);
    const result = await page.evaluate(async () => {
      const { model } = window.sonarInteractions;
      await new Promise(resolve => {
        setTimeout(resolve, 300);
      });
      model.performance.reset();
      const timer = setInterval(() => model.tick(10), 5);
      await new Promise(resolve => {
        setTimeout(resolve, 1050);
      });
      clearInterval(timer);
      return {
        ...model.performance.snapshot(),
        errors: window.sonarInteractions.state.errors,
      };
    });
    expect(result.errors).toEqual([]);
    expect(result.completed_frames).toBeGreaterThan(1);
    expect(result.completed_frames).toBeLessThanOrEqual(cadence.limit);
    expect(result.stages.sync_upload.count).toBeGreaterThan(1);
    expect(result.stages.sync_upload.count).toBeLessThanOrEqual(cadence.limit);
    await page.evaluate(() => window.sonarInteractions.close());
  });
}

test('box zoom emits settled ranges, Escape cancels a drag and double-click resets', async ({
  page,
}) => {
  await open(page);
  await page.getByTestId('toolbar-zoom').click();
  const viewport = await page.evaluate(
    () => window.sonarInteractions.state.chrome?.viewport
  );
  if (viewport === undefined) throw new Error('Missing viewport');
  const x = viewport.x + viewport.width * 0.3;
  const y = viewport.y + viewport.height * 0.3;
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + 100, y + 100);
  await expect(page.getByTestId('sonar-selection-box')).toBeVisible();
  await page.keyboard.press('Escape');
  await page.mouse.up();
  await expect(page.getByTestId('sonar-selection-box')).toBeHidden();
  expect(
    await page.evaluate(() => window.sonarInteractions.state.view?.axes)
  ).toEqual({});
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + 100, y + 100);
  await page.mouse.up();
  await expect
    .poll(() =>
      page.evaluate(() =>
        Object.keys(window.sonarInteractions.state.view?.axes ?? {})
      )
    )
    .toEqual(['x', 'y']);
  await page.mouse.dblclick(x + 30, y + 30);
  await expect
    .poll(() => page.evaluate(() => window.sonarInteractions.state.view?.axes))
    .toEqual({});
  await expect
    .poll(() =>
      page.evaluate(() =>
        window.sonarInteractions.messages.some(
          message => (message as { name?: string }).name === 'on_double_click'
        )
      )
    )
    .toBe(true);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('view preset permits navigation but not selection or selection callbacks', async ({
  page,
}) => {
  await open(page, { interactive: 'view', hover: false });
  await expect(page.getByTestId('toolbar-select')).toHaveCount(0);
  const [x, y] = await page.evaluate(() => window.sonarInteractions.point(10));
  await page.mouse.move(x, y);
  await page.keyboard.down('Shift');
  await page.mouse.down();
  await page.mouse.move(x + 20, y - 20);
  await page.mouse.up();
  await page.keyboard.up('Shift');
  await page.keyboard.press('Escape');
  expect(
    await page.evaluate(() =>
      window.sonarInteractions.messages.some(message =>
        ['on_select', 'on_deselect'].includes(
          (message as { name: string }).name
        )
      )
    )
  ).toBe(false);
  await page.evaluate(() => window.sonarInteractions.close());
});
