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
      '54px'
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
  await expect(page.locator('.sonar-tooltip-swatch')).toHaveCount(2);
  const box = await page.getByRole('tooltip').boundingBox();
  expect(box).not.toBeNull();
  expect(Math.abs(box!.y - point[1])).toBeLessThan(box!.height + 20);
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

test('all crosshairs track exact unified samples and drop hidden traces', async ({
  page,
}, testInfo) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { SceneModel } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    const { interactionScene } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as typeof InteractionScene;
    const options: Entry.SceneOptions = {
      rows: 100,
      groups: 2,
      chart: {
        legend: 'right',
        hover: 'x_unified',
        crosshair: 'all',
        fill_gradient: ['#38bdf800', '#38bdf8'],
      },
    };
    const { spec } = new SceneModel({ rows: 100 });
    spec.options = { ...spec.options, ...options.chart };
    spec.layers[0].mark = 'area';
    spec.layers[0].options = { ...spec.layers[0].options, ...options.chart };
    spec.layers[0].channels.y2 = {
      column: 'Base',
      slot: 'F2',
      type: 'f64',
      dtype: 'double',
    };
    const scene = interactionScene({ ...options, spec });
    const columns = new Map(
      [...scene.model.arena.columns].map(([name, data]) => [
        name,
        data.slice(0, 100),
      ])
    );
    columns.set('F2', new Float64Array(100));
    columns.set(
      'I0Lo',
      Int32Array.from(
        { length: 100 },
        (_, i) => (i % 50) * 2 + Math.floor(i / 50)
      )
    );
    scene.model.replace({
      rowKeys: Float64Array.from({ length: 100 }, (_, i) => i),
      columns,
    });
    window.sonarInteractions = scene;
  });
  await expect(page.getByTestId('sonar-legend-item')).toHaveCount(2);
  await settled(page);
  const point = await page.evaluate(() => window.sonarInteractions.point(20));
  await page.mouse.move(point[0] + 2, point[1] + 10);
  const markers = page.getByTestId('sonar-tracking-point');
  await expect(markers).toHaveCount(2);
  expect(
    await markers
      .locator('circle')
      .evaluateAll(
        elements =>
          new Set(elements.map(element => element.getAttribute('cx'))).size
      )
  ).toBe(2);
  /** Compare exact marker/line positions against decoded hits after live updates. */
  const verify = async (): Promise<void> => {
    const result = await page.evaluate(() => {
      const { state } = window.sonarInteractions;
      const { hits } = state.interaction!;
      const { viewport } = state.chrome!;
      return [
        ...document.querySelectorAll('[data-testid="sonar-tracking-point"]'),
      ].map((node, i) => {
        const marker = node.querySelector('circle')!;
        const lines = node.querySelectorAll('line');
        const x = viewport.x + hits[i].x * viewport.width;
        const y = viewport.y + (1 - hits[i].y) * viewport.height;
        return {
          marker:
            Math.abs(Number(marker.getAttribute('cx')) - x) < 0.001 &&
            Math.abs(Number(marker.getAttribute('cy')) - y) < 0.001,
          lines:
            Number(lines[0].getAttribute('x1')) === x &&
            Number(lines[1].getAttribute('y1')) === y,
          color:
            getComputedStyle(marker).fill ===
            getComputedStyle(
              document.querySelectorAll('.sonar-tooltip-swatch')[i]
            ).backgroundColor,
        };
      });
    });
    expect(
      result.every(value => value.marker && value.lines && value.color)
    ).toBe(true);
  };
  await verify();
  const before = await page.getByRole('tooltip').innerText();
  await page.evaluate(() => window.sonarInteractions.model.tick(100, 0.5));
  await expect
    .poll(() => page.getByRole('tooltip').innerText())
    .not.toBe(before);
  await verify();
  await page.screenshot({
    path: testInfo.outputPath('all-trace-crosshairs.png'),
  });
  await page.getByTestId('sonar-legend-item').first().click();
  await expect(page.getByTestId('sonar-legend-item').first()).toHaveAttribute(
    'aria-pressed',
    'false'
  );
  await page.mouse.move(point[0] + 3, point[1] + 10);
  await expect(markers).toHaveCount(1);
  expect(
    await page.evaluate(() => window.sonarInteractions.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('explicit pointer hover placement is measured correctly before any zoom', async ({
  page,
}, testInfo) => {
  await openScene(page, {
    rows: 100,
    groups: 2,
    chart: { hover: 'x_unified', hover_anchor: 'pointer', hover_side: 'left' },
  });

  const point = await page.evaluate(() => window.sonarInteractions.point(70));
  await page.mouse.move(...point);
  await expect(page.getByRole('tooltip')).toBeVisible();
  const box = await page.getByRole('tooltip').boundingBox();
  expect(box!.x + box!.width).toBeLessThanOrEqual(point[0]);
  expect(box!.x).toBeGreaterThanOrEqual(0);
  expect(box!.y).toBeGreaterThanOrEqual(0);
  await page.screenshot({ path: testInfo.outputPath('hover-polish.png') });
  await page.evaluate(() => window.sonarInteractions.close());
});

test('short panes allow complete hover details within the chart, including long values', async ({
  page,
}, testInfo) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { SceneModel } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    const { interactionScene } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as typeof InteractionScene;
    const base = new SceneModel({ point: true }).spec;
    const options = {
      ...base.options,
      legend: false,
      hover: 'x',
      hover_template: `%{label}\nx: %{x}\ny: %{y}\nDetail: ${'LongUnbrokenValue'.repeat(
        4
      )}`,
    };
    const spec = {
      ...base,
      options,
      layout: {
        ...base.layout,
        kind: 'vstack' as const,
        pane: null,
        weights: [3, 1, 2],
        children: [0, 1, 2].map(id => ({
          ...base.layout,
          pane: `p${id}`,
        })),
      },
      panes: [0, 1, 2].map(id => ({
        ...base.panes[0],
        id: `p${id}`,
        layers: [id],
      })),
      layers: [0, 1, 2].map(id => ({
        ...base.layers[0],
        id,
        options,
      })),
    };
    window.sonarInteractions = interactionScene({
      spec,
      rows: 90,
      groups: 1,
      point: true,
    });
    document.querySelector<HTMLElement>('#chart')!.style.fontSize = '18px';
  });
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  for (const slot of [46, 74]) {
    const point = await page.evaluate(
      index => window.sonarInteractions.point(index),
      slot
    );
    await page.mouse.move(...point);
    await expect
      .poll(() =>
        page.evaluate(
          () => window.sonarInteractions.state.interaction?.hits[0]?.pane
        )
      )
      .toBe(`p${slot % 3}`);
    const tooltip = page.getByRole('tooltip');
    await expect(tooltip).toBeVisible();
    await expect(tooltip).toHaveAttribute('data-scrollable', 'false');
    const measured = await tooltip.evaluate(element => {
      const { state } = window.sonarInteractions;
      const { pane } = state.interaction!.hits[0];
      const viewport = state.chrome!.axes.find(axis => axis.pane === pane)!
        .viewport!;
      const host = document.querySelector('#chart')!.getBoundingClientRect();
      const bounds = element.getBoundingClientRect();
      return {
        paneHeight: viewport.height,
        height: bounds.height,
        inside:
          bounds.left >= host.left &&
          bounds.top >= host.top &&
          bounds.right <= host.right &&
          bounds.bottom <= host.bottom,
        clippedX: element.scrollWidth > element.clientWidth,
        clippedY: element.scrollHeight > element.clientHeight,
      };
    });
    expect(measured.inside).toBe(true);
    expect(measured.clippedX).toBe(false);
    expect(measured.clippedY).toBe(false);
    if (slot === 46) {
      expect(measured.height).toBeGreaterThan(measured.paneHeight);
    }
    await page.screenshot({
      path: testInfo.outputPath(`unclipped-hover-${slot}.png`),
    });
  }
  expect(
    await page.evaluate(() => window.sonarInteractions.state.errors)
  ).toEqual([]);
  await page.evaluate(() => window.sonarInteractions.close());
});

test('scatter legend masks and PNG swatches preserve group symbols', async ({
  page,
}, testInfo) => {
  await openScene(page, {
    rows: 99,
    groups: 3,
    point: true,
    chart: {
      legend: 'top',
      color: 'red',
      by_style: ['symbol'],
      symbol_sequence: ['circle', 'diamond', 'triangle'],
    },
  });
  const swatches = page.locator('.sonar-legend-swatch');
  await expect(swatches).toHaveCount(3);
  expect(
    await swatches.evaluateAll(elements =>
      elements.map(element => element.getAttribute('data-symbol'))
    )
  ).toEqual(['circle', 'diamond', 'triangle']);
  const counts: number[] = [];
  for (const swatch of await swatches.all()) {
    const png = await swatch.screenshot();
    counts.push(
      await page.evaluate(async encoded => {
        const image = new Image();
        image.src = `data:image/png;base64,${encoded}`;
        await image.decode();
        const canvas = document.createElement('canvas');
        canvas.width = image.width;
        canvas.height = image.height;
        const context = canvas.getContext('2d')!;
        context.drawImage(image, 0, 0);
        const pixels = context.getImageData(
          0,
          0,
          canvas.width,
          canvas.height
        ).data;
        let red = 0;
        for (let i = 0; i < pixels.length; i += 4) {
          if (pixels[i] > 160 && pixels[i + 1] < 100) red += 1;
        }
        return red;
      }, png.toString('base64'))
    );
  }
  expect(counts[0]).toBeGreaterThan(counts[1]);
  expect(counts[1]).toBeGreaterThan(counts[2]);
  expect(counts[2]).toBeGreaterThan(20);
  const exported = await page.evaluate(async () => {
    const scene = window.sonarInteractions;
    const bitmap = await createImageBitmap(await scene.controller.png());
    const canvas = document.createElement('canvas');
    canvas.width = bitmap.width;
    canvas.height = bitmap.height;
    const context = canvas.getContext('2d')!;
    context.fillStyle = '#fff';
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.drawImage(bitmap, 0, 0);
    bitmap.close();
    const host = document.querySelector('#chart')!.getBoundingClientRect();
    return [...document.querySelectorAll('.sonar-legend-swatch')].map(
      element => {
        const rect = element.getBoundingClientRect();
        const pixels = context.getImageData(
          rect.x - host.x,
          rect.y - host.y,
          rect.width,
          rect.height
        ).data;
        let red = 0;
        for (let i = 0; i < pixels.length; i += 4) {
          if (pixels[i] > 160 && pixels[i + 1] < 100) red += 1;
        }
        return red;
      }
    );
  });
  for (const [index, count] of exported.entries()) {
    expect(Math.abs(count - counts[index])).toBeLessThan(20);
  }
  expect(exported[0]).toBeGreaterThan(exported[1]);
  expect(exported[1]).toBeGreaterThan(exported[2]);
  expect(exported[2]).toBeGreaterThan(20);
  await page.screenshot({
    path: testInfo.outputPath('group-symbol-swatches.png'),
  });
  await page.evaluate(() => window.sonarInteractions.close());
});
test('hover swatches use picked row colors and symbols without legend entries', async ({
  page,
}, testInfo) => {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { SceneModel } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as typeof Entry;
    const { interactionScene } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as typeof InteractionScene;
    const options = {
      rows: 99,
      groups: 3,
      point: true,
      styled: true,
      chart: {
        hover: 'x',
        legend: false,
        show_legend: false,
        by_style: ['symbol'],
        symbol_sequence: ['circle', 'diamond', 'triangle'],
        color_scale: ['red', 'blue'],
      },
    } satisfies Entry.SceneOptions;
    const { spec } = new SceneModel(options);
    spec.layers[0].channels.color = spec.layers[0].channels.y;
    window.sonarInteractions = interactionScene({ ...options, spec });
  });
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  await expect(page.getByTestId('sonar-legend-item')).toHaveCount(0);
  for (const [index, symbol] of ['circle', 'diamond', 'triangle'].entries()) {
    const point = await page.evaluate(
      slot => window.sonarInteractions.point(slot),
      index * 33 + 16
    );
    await page.mouse.move(...point);
    const swatch = page.locator('.sonar-tooltip-swatch');
    await expect(swatch).toBeVisible();
    await expect(swatch).toHaveAttribute('data-symbol', symbol);
    const style = await swatch.evaluate(element => ({
      color: getComputedStyle(element).backgroundColor,
      image: getComputedStyle(element).backgroundImage,
      mask: getComputedStyle(element).maskImage,
    }));
    expect(style.image).toBe('none');
    expect(style.mask).toContain('data:image/svg+xml');
    const expected = await page.evaluate(() => {
      const { state, model } = window.sonarInteractions;
      const hit = state.interaction!.hits[0];
      const values = Array.from(model.arena.columns.get('F0')!, Number);
      const low = Math.min(...values);
      const high = Math.max(...values);
      const fraction = (Number(hit.values.color) - low) / (high - low);
      return `rgb(${Math.round(255 * (1 - fraction))}, 0, ${Math.round(
        255 * fraction
      )})`;
    });
    expect(style.color).toBe(expected);
  }
  await page.evaluate(() => window.sonarInteractions.model.style('#00ff00'));
  await expect(page.locator('.sonar-tooltip-swatch')).toHaveCSS(
    'background-color',
    'rgb(0, 255, 0)'
  );
  await page.screenshot({ path: testInfo.outputPath('picked-row-swatch.png') });
  expect(
    await page.evaluate(() => window.sonarInteractions.state.errors)
  ).toEqual([]);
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
