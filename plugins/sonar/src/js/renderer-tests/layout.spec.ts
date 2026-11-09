import { expect, test, type Page } from '@playwright/test';
import type * as Scene from './interactionScene';
import type { Spec, Layout } from '../src/spec/sonar-spec';
import type { ChartAxis } from '../src/render/SonarRenderer';
import type { Scalar } from '../src/render/values';

declare global {
  interface Window {
    layoutScene: ReturnType<typeof Scene.interactionScene>;
  }
}

/** Mount real multi-pane controls while using the production schema and GPU backend. */
async function open(
  page: Page,
  kind:
    | 'nested'
    | 'stack'
    | 'overlay'
    | 'axes'
    | 'many-axes'
    | 'time-y'
    | 'inset'
    | 'broadcast' = 'stack'
): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(async mode => {
    const { SceneModel } = await import('/renderer-tests/entry.ts' as string);
    const { interactionScene } = await import(
      '/renderer-tests/interactionScene.tsx' as string
    );
    const base: Spec = new SceneModel({ point: true }).spec;
    /** Keep each test's layout literal obvious while reusing valid leaf metadata. */
    const leaf = (id: number): Layout => ({ ...base.layout, pane: `p${id}` });
    const branch = (
      nodeKind: Layout['kind'],
      children: Layout[],
      shareX = false,
      weights: number[] = []
    ): Layout => ({
      kind: nodeKind,
      pane: null,
      children,
      weights,
      share_x: shareX,
      share_y: false,
    });
    const count = ['stack', 'broadcast', 'inset'].includes(mode) ? 2 : 4;
    let layout = branch('vstack', [leaf(0), leaf(1)], true);
    if (mode === 'nested') {
      layout = branch(
        'vstack',
        [
          branch(
            'vstack',
            [branch('hstack', [leaf(0), leaf(1)]), leaf(2)],
            true
          ),
          leaf(3),
        ],
        true,
        [3, 1]
      );
    }
    if (mode === 'overlay') {
      layout = branch('overlay', [
        branch('vstack', [leaf(0), leaf(1)], true),
        branch('hstack', [leaf(2), leaf(3)]),
      ]);
    }
    const options = {
      ...base.options,
      toolbar: true,
      legend: false,
      hover: 'x_unified',
      events: ['on_select', 'on_double_click', 'on_relayout'],
    };
    let value: Spec = {
      ...base,
      options,
      layout,
      panes: Array.from({ length: count }, (_, id) => ({
        ...base.panes[0],
        id: `p${id}`,
        layers: [id],
      })),
      layers: Array.from({ length: count }, (_, id) => ({
        ...base.layers[0],
        id,
        options,
      })),
    };
    if (mode === 'axes') {
      value = {
        ...value,
        layout: leaf(0),
        panes: [
          {
            ...base.panes[0],
            layers: [0, 1, 2, 3],
            axes: {
              x: base.panes[0].axes.x,
              'top-time': {
                type: 'time',
                side: 'top',
                options: { calendar: 'USNYSE' },
              },
              ...Object.fromEntries(
                Array.from({ length: 4 }, (_, i) => [
                  `y${i}`,
                  { ...base.panes[0].axes.y, side: i === 0 ? 'left' : 'right' },
                ])
              ),
            },
          },
        ],
        layers: value.layers.map((layer, i) => ({
          ...layer,
          y_axis: `y${i}`,
          x_axis: i === 3 ? 'top-time' : 'x',
          ...(i === 3
            ? {
                channels: {
                  ...layer.channels,
                  x: { ...layer.channels.x, dtype: 'java.time.Instant' },
                },
              }
            : {}),
        })),
      };
    }
    if (mode === 'broadcast') {
      value = {
        ...value,
        panes: value.panes.map((pane, i) => ({ ...pane, layers: [i, i + 2] })),
        layers: [
          ...value.layers,
          ...value.layers.map((layer, i) => ({
            ...layer,
            id: i + 2,
            mark: 'rule',
            channels: { x: layer.channels.x },
          })),
        ],
      };
    }
    if (mode === 'inset') {
      value = {
        ...value,
        options: { ...options, legend: 'right' },
        layout: branch('overlay', [leaf(0), leaf(1)]),
        panes: value.panes.map((pane, i) => ({
          ...pane,
          axes: { ...pane.axes, x: { ...pane.axes.x, type: 'time' } },
          options:
            i === 0
              ? pane.options
              : { ...pane.options, rect: [0.6, 0.1, 0.35, 0.5] },
        })),
        layers: value.layers.map((layer, i) => ({
          ...layer,
          channels: {
            ...layer.channels,
            x: { ...layer.channels.x, dtype: 'java.time.Instant' },
            y: { ...layer.channels.y, column: i === 0 ? 'Price' : 'Volume' },
          },
        })),
      };
    }
    if (mode === 'time-y') {
      value = {
        ...value,
        layout: leaf(0),
        panes: [
          {
            ...base.panes[0],
            layers: [0],
            axes: {
              ...base.panes[0].axes,
              y: { ...base.panes[0].axes.y, type: 'auto' },
            },
          },
        ],
        layers: [
          {
            ...base.layers[0],
            channels: {
              x: { column: 'Price', slot: 'F1', type: 'f64', dtype: 'double' },
              y: { ...base.layers[0].channels.x, dtype: 'java.time.Instant' },
            },
          },
        ],
      };
    }
    if (mode === 'many-axes') {
      const layers = Array.from({ length: 40 }, (_, id) => ({
        ...base.layers[0],
        id,
        y_axis: `y${id}`,
        options,
        channels: {
          ...base.layers[0].channels,
          ...Object.fromEntries(
            Array.from({ length: 38 }, (__, i) => [
              `hover:${i}`,
              base.layers[0].channels.y,
            ])
          ),
        },
      }));
      value = {
        ...value,
        layout: leaf(0),
        layers,
        panes: [
          {
            ...base.panes[0],
            layers: layers.map(layer => layer.id),
            axes: {
              x: base.panes[0].axes.x,
              ...Object.fromEntries(
                layers.map(layer => [
                  layer.y_axis,
                  { ...base.panes[0].axes.y, side: 'right' },
                ])
              ),
            },
          },
        ],
      };
      const host = document.getElementById('chart');
      if (host === null) throw new Error('Missing host');
      host.style.width = '4000px';
      host.style.height = '1000px';
    }
    window.layoutScene = interactionScene(
      {
        spec: value,
        rows: 400,
        groups: 2,
        point: true,
        ...(mode === 'time-y'
          ? { origin: '1800000000000000000', doubleOrigin: 100 }
          : {}),
        ...(mode === 'inset'
          ? { origin: '1800000000000000000', integerStep: '100000000' }
          : {}),
      },
      undefined,
      mode !== 'inset'
        ? undefined
        : (axis: ChartAxis, raw: Scalar) => {
            // Unit tests verify Deephaven i18n; this adapter gives browser fixtures readable labels.
            const pattern = axis.options.tick_format;
            if (axis.scale.type === 'time') {
              const iso = new Date(
                Number(BigInt(raw) / BigInt(1000000))
              ).toISOString();
              if (pattern === 'yyyy-MM-dd z') return `${iso.slice(0, 10)} UTC`;
              if (pattern === 'yyyy-MM-dd') return iso.slice(0, 10);
              if (typeof pattern === 'string' && pattern.startsWith('HH:mm')) {
                return iso.slice(11, 11 + pattern.length);
              }
              return iso;
            }
            return Number(raw).toLocaleString('en-US', {
              maximumFractionDigits:
                typeof pattern === 'string'
                  ? pattern.split('.')[1]?.length ?? 0
                  : 6,
            });
          }
    );
  }, kind);
  await expect(page.getByTestId('toolbar-reset')).toBeVisible();
  await expect
    .poll(() =>
      page.evaluate(() => window.layoutScene.state.chrome?.axes.length)
    )
    .toBeGreaterThan(0);
  if (kind === 'inset') {
    await expect
      .poll(() =>
        page
          .locator('#chart')
          .evaluate(host =>
            parseFloat(host.style.getPropertyValue('--sn-legend-dock-width'))
          )
      )
      .toBeGreaterThan(0);
    await page.evaluate(
      () =>
        new Promise<void>(resolve => {
          requestAnimationFrame(() => requestAnimationFrame(() => resolve()));
        })
    );
  }
}

test('nested weighted panes render separate marks and keep all panes ticking', async ({
  page,
}) => {
  await open(page, 'nested');
  const result = await page.evaluate(async () => {
    const scene = window.layoutScene;
    const bitmap = await createImageBitmap(await scene.controller.png());
    const canvas = document.createElement('canvas');
    canvas.width = bitmap.width;
    canvas.height = bitmap.height;
    const context = canvas.getContext('2d');
    if (context === null) throw new Error('Missing export pixels');
    context.fillStyle = '#fff';
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.drawImage(bitmap, 0, 0);
    bitmap.close();
    const points = [40, 41, 42, 43].map(slot => scene.point(slot));
    const ink = points.map(([x, y]) => {
      const pixel = context.getImageData(
        Math.round(x * devicePixelRatio),
        Math.round(y * devicePixelRatio),
        1,
        1
      ).data;
      return 765 - pixel[0] - pixel[1] - pixel[2];
    });
    return {
      ink,
      panes: [...new Set(scene.state.chrome?.axes.map(axis => axis.pane))],
    };
  });
  expect(result.panes).toHaveLength(4);
  expect(result.ink.every(value => value > 100)).toBe(true);
  await page.screenshot({ path: test.info().outputPath('nested-layout.png') });
  await page.evaluate(() => window.layoutScene.model.tick(400, 0.3));
  const [x, y] = await page.evaluate(() => window.layoutScene.point(43));
  await page.mouse.move(x, y);
  await expect
    .poll(() =>
      page.evaluate(() => window.layoutScene.state.interaction?.hits[0]?.pane)
    )
    .toBe('p3');
  expect(await page.evaluate(() => window.layoutScene.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.layoutScene.close());
});

test('positioned insets render and resolve interaction to the topmost pane', async ({
  page,
}) => {
  await open(page, 'inset');
  const result = await page.evaluate(() => {
    const scene = window.layoutScene;
    const main = scene.state.chrome?.axes.find(axis => axis.pane === 'p0')
      ?.viewport;
    const inset = scene.state.chrome?.axes.find(axis => axis.pane === 'p1')
      ?.viewport;
    if (main === undefined || inset === undefined) {
      throw new Error('Missing pane');
    }
    return {
      smaller: inset.width < main.width && inset.height < main.height,
      placed: inset.x > main.x && inset.y > main.y,
    };
  });
  expect(result).toEqual({ smaller: true, placed: true });
  const point = await page.evaluate(() => window.layoutScene.point(101));
  await page.mouse.move(point[0], point[1]);
  await expect
    .poll(() =>
      page.evaluate(() => window.layoutScene.state.interaction?.hits[0]?.pane)
    )
    .toBe('p1');
  expect(await page.evaluate(() => window.layoutScene.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.layoutScene.close());
});

test('forty named axes and forty channels render within real WebGPU binding limits', async ({
  page,
}) => {
  await open(page, 'many-axes');
  await expect(page.locator('[data-sonar-axis]')).toHaveCount(41);
  const result = await page.evaluate(async () => {
    const blob = await window.layoutScene.controller.png();
    const bitmap = await createImageBitmap(blob);
    const snapshot = {
      width: bitmap.width,
      axes: window.layoutScene.state.chrome?.axes.length,
      channels: Object.keys(window.layoutScene.model.spec.layers[0].channels)
        .length,
      errors: window.layoutScene.state.errors,
    };
    bitmap.close();
    return snapshot;
  });
  expect(result.axes).toBe(41);
  expect(result.channels).toBe(40);
  expect(result.width).toBe(
    4000 * (await page.evaluate(() => devicePixelRatio))
  );
  expect(result.errors).toEqual([]);
  await page.evaluate(() => window.layoutScene.close());
});

for (const dark of [false, true]) {
  test(`inset labels fit, backgrounds occlude marks, and legend names fit (${
    dark ? 'dark' : 'light'
  })`, async ({ page }) => {
    await open(page, 'inset');
    await page.evaluate(night => {
      const host = document.getElementById('chart');
      if (host === null) throw new Error('Missing host');
      host.style.setProperty('--sn-background', night ? '#20242b' : '#ffffff');
      host.style.setProperty('--sn-foreground', night ? '#e4e7eb' : '#20242b');
      host.style.backgroundColor = night ? '#20242b' : '#ffffff';
      window.layoutScene.model.keys.apply({
        type: 'delta',
        added: { rowKeys: new Float64Array(), columns: new Map() },
        modified: { rowKeys: new Float64Array(), columns: new Map() },
        removed: Float64Array.of(0, 1),
      });
      window.layoutScene.model.tick(400);
    }, dark);
    const labels = page.locator('.sonar-legend-label');
    await expect
      .poll(async () => (await labels.allTextContents()).sort())
      .toEqual(['Price', 'Price', 'Volume', 'Volume']);
    expect(
      await labels.evaluateAll(elements =>
        elements
          .filter(
            element =>
              element.scrollWidth > element.clientWidth + 1 ||
              [...element.children].some(
                line => line.scrollWidth > line.clientWidth + 1
              )
          )
          .map(element => ({
            text: element.textContent,
            width: element.clientWidth,
            scroll: element.scrollWidth,
            font: getComputedStyle(element).font,
            parentWidth: element.parentElement?.clientWidth,
            columns: element.parentElement
              ? getComputedStyle(element.parentElement).gridTemplateColumns
              : '',
            lines: [...element.children].map(line => ({
              width: line.clientWidth,
              scroll: line.scrollWidth,
            })),
          }))
      )
    ).toEqual([]);
    for (const width of [800, 540]) {
      await page.locator('#chart').evaluate((host, size) => {
        host.style.setProperty('width', `${size}px`);
      }, width);
      await expect
        .poll(() => page.evaluate(() => window.layoutScene.state.chrome?.width))
        .toBe(width);
      const axes = page.locator('[data-sonar-pane="p1"]');
      expect(await axes.count()).toBe(2);
      const boxes = await page
        .getByTestId('axis-["p1","x"]')
        .locator('text:not([data-testid="axis-context"])')
        .evaluateAll(elements =>
          elements.map(element => {
            const rect = element.getBoundingClientRect();
            return { left: rect.left, right: rect.right };
          })
        );
      for (let i = 1; i < boxes.length; i += 1) {
        expect(boxes[i].left).toBeGreaterThan(boxes[i - 1].right);
      }
      expect(boxes.length).toBeGreaterThan(0);
    }
    await page.locator('#chart').evaluate(host => {
      host.style.setProperty('width', '800px');
    });
    await expect
      .poll(() => page.evaluate(() => window.layoutScene.state.chrome?.width))
      .toBe(800);
    const covered = await page.evaluate(() => {
      const scene = window.layoutScene;
      const tile = scene.state.chrome?.axes.find(axis => axis.pane === 'p1')
        ?.backdrop;
      if (tile === undefined) throw new Error('Missing inset background');
      for (const item of scene.state.interaction?.items ?? []) {
        if (item.layer === 1) {
          scene.controller.interactions.legend(item.id, false);
        }
      }
      for (let slot = 0; slot < 400; slot += 2) {
        const [x, y] = scene.point(slot);
        if (
          x > tile.x + 4 &&
          x < tile.x + tile.width - 4 &&
          y > tile.y + 4 &&
          y < tile.y + tile.height - 4
        ) {
          return [x, y];
        }
      }
      throw new Error('No lower mark intersects the inset');
    });
    const sample = await page.evaluate(async ([x, y]) => {
      const scene = window.layoutScene;
      const bitmap = await createImageBitmap(await scene.controller.png());
      const canvas = document.createElement('canvas');
      canvas.width = bitmap.width;
      canvas.height = bitmap.height;
      const context = canvas.getContext('2d');
      if (context === null) throw new Error('Missing export pixels');
      context.drawImage(bitmap, 0, 0);
      bitmap.close();
      const pixel = [
        ...context.getImageData(
          Math.round(x * devicePixelRatio),
          Math.round(y * devicePixelRatio),
          1,
          1
        ).data,
      ];
      return {
        pixel,
        hit: await scene.controller.interactions.contextHit(x, y),
        errors: scene.state.errors,
      };
    }, covered);
    expect(
      Math.max(...sample.pixel.slice(0, 3)) -
        Math.min(...sample.pixel.slice(0, 3))
    ).toBeLessThan(20);
    expect(sample.hit).toBeUndefined();
    expect(sample.errors).toEqual([]);
    await page.evaluate(() => {
      for (const item of window.layoutScene.state.interaction?.items ?? []) {
        if (item.layer === 1 && item.hidden) {
          window.layoutScene.controller.interactions.legend(item.id, false);
        }
      }
    });
    await page.screenshot({ path: test.info().outputPath('inset.png') });
    await page.evaluate(() => window.layoutScene.close());
  });
}

test('broadcast rules render in both panes on the same canvas', async ({
  page,
}) => {
  await open(page, 'broadcast');
  const png = await page.evaluate(async () => {
    const scene = window.layoutScene;
    const bitmap = await createImageBitmap(await scene.controller.png());
    const canvas = document.createElement('canvas');
    canvas.width = bitmap.width;
    canvas.height = bitmap.height;
    const context = canvas.getContext('2d');
    if (context === null) throw new Error('Missing rule pixels');
    context.fillStyle = '#fff';
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.drawImage(bitmap, 0, 0);
    bitmap.close();
    const ink = [42, 43].map(slot => {
      const [x, y] = scene.point(slot);
      const pixel = context.getImageData(
        Math.round(x * devicePixelRatio),
        Math.round(y * devicePixelRatio),
        1,
        1
      ).data;
      return 765 - pixel[0] - pixel[1] - pixel[2];
    });
    return {
      ink,
      layers: scene.model.spec.panes.map(pane => pane.layers.length),
      marks: scene.model.spec.layers.map(layer => layer.mark),
      errors: scene.state.errors,
    };
  });
  expect(png.layers).toEqual([2, 2]);
  expect(png.marks.slice(2)).toEqual(['rule', 'rule']);
  expect(png.ink.every(value => value > 100)).toBe(true);
  expect(png.errors).toEqual([]);
  await page.evaluate(() => window.layoutScene.close());
});

test('time on y retains nanosecond identities through rendering and hover', async ({
  page,
}) => {
  await open(page, 'time-y');
  const [x, y] = await page.evaluate(() => window.layoutScene.point(40));
  await page.mouse.move(x, y);
  await expect
    .poll(() =>
      page.evaluate(
        () => window.layoutScene.state.interaction?.hits[0]?.values.y
      )
    )
    .toBe('1800000000000000040');
  const axes = await page.evaluate(
    () =>
      window.layoutScene.state.chrome?.axes.map(axis => [
        axis.dimension,
        axis.scale.type,
      ])
  );
  expect(axes).toEqual([
    ['x', 'linear'],
    ['y', 'time'],
  ]);
  expect(await page.evaluate(() => window.layoutScene.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.layoutScene.close());
});

test('wheel shares only x, axis drag and selection remain local to the active pane', async ({
  page,
}) => {
  await open(page);
  await expect(page.locator('[data-sonar-axis]')).toHaveCount(3);
  const [x, y] = await page.evaluate(() => window.layoutScene.point(40));
  await page.mouse.move(x, y);
  await page.mouse.wheel(0, -180);
  await expect
    .poll(() =>
      page.evaluate(
        () => Object.keys(window.layoutScene.state.view?.axes ?? {}).length
      )
    )
    .toBe(3);
  const ranges = await page.evaluate(() => window.layoutScene.state.view?.axes);
  expect(ranges?.['["p0","x"]']).toEqual(ranges?.['["p1","x"]']);
  expect(ranges?.['["p0","y"]']).toBeDefined();
  expect(ranges?.['["p1","y"]']).toBeUndefined();
  await page.getByTestId('toolbar-reset').click();
  const right = page.locator('[data-sonar-axis=\'["p1","y"]\'] rect');
  const rect = await right.boundingBox();
  if (rect === null) throw new Error('Missing second pane axis');
  await page.mouse.move(rect.x + rect.width / 2, rect.y + rect.height / 2);
  await page.mouse.down();
  await page.mouse.move(rect.x + rect.width / 2, rect.y + rect.height / 2 - 20);
  await page.mouse.up();
  await expect
    .poll(() =>
      page.evaluate(() =>
        Object.keys(window.layoutScene.state.view?.axes ?? {})
      )
    )
    .toEqual(['["p1","y"]']);
  await page.getByTestId('toolbar-reset').click();
  await page.getByTestId('toolbar-select').click();
  const [sx, sy] = await page.evaluate(() => window.layoutScene.point(41));
  await page.mouse.move(sx - 5, sy - 5);
  await page.mouse.down();
  await page.mouse.move(sx + 5, sy + 5);
  await page.mouse.up();
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.layoutScene.messages.filter(
            message =>
              message !== null &&
              typeof message === 'object' &&
              'name' in message &&
              message.name === 'on_select'
          ).length
      )
    )
    .toBe(1);
  expect(
    await page.evaluate(() => {
      const event = window.layoutScene.messages.find(
        message =>
          message !== null &&
          typeof message === 'object' &&
          'name' in message &&
          message.name === 'on_select'
      );
      if (
        event === null ||
        typeof event !== 'object' ||
        !('payload' in event) ||
        event.payload === null ||
        typeof event.payload !== 'object' ||
        !('pane' in event.payload)
      ) {
        throw new Error('Missing selection event');
      }
      return event.payload.pane;
    })
  ).toBe('p1');
  expect(await page.evaluate(() => window.layoutScene.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.layoutScene.close());
});

test('three outward right axes zoom only their bound layers', async ({
  page,
}) => {
  await open(page, 'axes');
  const axes = await page.evaluate(
    () =>
      window.layoutScene.state.chrome?.axes
        .filter(axis => axis.side === 'right')
        .map(axis => axis.offset)
  );
  expect(axes).toEqual([0, 64, 128]);
  expect(
    await page.evaluate(
      () =>
        window.layoutScene.state.chrome?.axes
          .filter(axis => axis.dimension === 'x')
          .map(axis => [
            axis.side,
            axis.scale.type,
            axis.options.calendar ?? null,
          ])
    )
  ).toEqual([
    ['bottom', 'linear', null],
    ['top', 'time', 'USNYSE'],
  ]);
  const axis = page.locator('[data-sonar-axis="y2"] rect');
  const rect = await axis.boundingBox();
  if (rect === null) throw new Error('Missing named right axis');
  await page.mouse.move(rect.x + rect.width / 2, rect.y + rect.height / 2);
  await page.mouse.down();
  await page.mouse.move(rect.x + rect.width / 2, rect.y + rect.height / 2 - 20);
  await page.mouse.up();
  await expect
    .poll(() =>
      page.evaluate(() =>
        Object.keys(window.layoutScene.state.view?.axes ?? {})
      )
    )
    .toEqual(['y2']);
  expect(await page.evaluate(() => window.layoutScene.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.layoutScene.close());
});

test('incompatible trees superimpose and hover resolves the topmost visible pane', async ({
  page,
}) => {
  await open(page, 'overlay');
  const [x, y] = await page.evaluate(() => window.layoutScene.point(43));
  await page.mouse.move(x, y);
  await expect
    .poll(() =>
      page.evaluate(() => window.layoutScene.state.interaction?.hits[0]?.pane)
    )
    .toBe('p3');
  expect(await page.evaluate(() => window.layoutScene.state.errors)).toEqual(
    []
  );
  await page.evaluate(() => window.layoutScene.close());
});
