import { expect, test, type Page } from '@playwright/test';
import type { interactionScene } from './interactionScene';
import type { SceneModel } from './entry';
import type { Spec } from '../src/spec/sonar-spec';
import type { ColumnData } from '../src/transport/DeltaSource';

declare global {
  interface Window {
    sonarLod: ReturnType<typeof interactionScene>;
    sonarLodReplace: (level: number) => void;
  }
}

/** Mount transport-shaped aggregate rows with real GPU geometry, hover and global bounds. */
async function open(page: Page): Promise<void> {
  await page.goto('/renderer-tests/');
  await page.evaluate(async () => {
    const { SceneModel: Model } = (await import(
      '/renderer-tests/entry.ts' as string
    )) as { SceneModel: typeof SceneModel };
    const { interactionScene: create } = (await import(
      '/renderer-tests/interactionScene.tsx' as string
    )) as { interactionScene: typeof interactionScene };
    const base = new Model({ rows: 0 }).spec;
    const layer = base.layers[0];
    const spec: Spec = {
      ...base,
      levels: [0, 1, 2],
      options: { toolbar: true, legend: false, hover: true },
      layers: [
        {
          ...layer,
          options: {
            color: 'red',
            lod: { algorithm: 'm4', widths: ['1', '4'], max_raw_rows: 100 },
          },
          channels: {
            ...layer.channels,
            'lod:start': {
              ...layer.channels.x,
              column: '__lod_start',
              slot: 'I1',
            },
            'lod:end': { ...layer.channels.x, column: '__lod_end', slot: 'I2' },
            'lod:count': {
              ...layer.channels.x,
              column: '__lod_count',
              slot: 'I3',
            },
            'lod:min': { ...layer.channels.y, column: '__lod_min', slot: 'F1' },
            'lod:max': { ...layer.channels.y, column: '__lod_max', slot: 'F2' },
            'lod:first': {
              ...layer.channels.y,
              column: '__lod_first',
              slot: 'F3',
            },
            'lod:last': {
              ...layer.channels.y,
              column: '__lod_last',
              slot: 'F4',
            },
          },
        },
      ],
    };
    const scene = create({ spec, rows: 0, groups: 1, profiling: true });
    window.sonarLod = scene;
    scene.model.keys.apply({
      type: 'delta',
      added: {
        rowKeys: new Float64Array([10]),
        columns: new Map<string, ColumnData>([
          ['Kind', new Int32Array([3])],
          ['Layer', new Int32Array([0])],
          ['Axis', ['']],
          ['Id', new BigInt64Array([BigInt(99)])],
          ['Key', ['lod:0']],
          ['Order', new BigInt64Array([BigInt(0)])],
          ['Label', ['{"count":1000000,"x":["0","1000"],"y":["-10","10"]}']],
        ]),
      },
      modified: { rowKeys: new Float64Array(), columns: new Map() },
      removed: new Float64Array(),
    });
    /** Simulate a completed replacement snapshot; remote request lifecycle is tested separately. */
    window.sonarLodReplace = (level: number): void => {
      scene.model.replace({
        rowKeys: new Float64Array([0, 1, 2]),
        columns: new Map<string, ColumnData>([
          ['Layer', new Int32Array(3)],
          ['Lod', Int32Array.from([level, level, level])],
          ['GroupId', BigInt64Array.from([BigInt(1), BigInt(1), BigInt(1)])],
          ['RowIdHi', new Int32Array(3)],
          ['RowIdLo', new Int32Array([1, 2, 3])],
          ['I0Hi', new Int32Array(3)],
          ['I0Lo', new Int32Array([100, 150, 200])],
          ['F0', new Float64Array([0, 5, 0])],
          ['I1Hi', new Int32Array(3)],
          ['I1Lo', new Int32Array(3)],
          ['I2Hi', new Int32Array(3)],
          ['I2Lo', new Int32Array([1000, 1000, 1000])],
          ['I3Hi', new Int32Array(3)],
          ['I3Lo', new Int32Array([100000, 100000, 100000])],
          ['F1', new Float64Array(3)],
          ['F2', new Float64Array([5, 5, 5])],
          ['F3', new Float64Array(3)],
          ['F4', new Float64Array(3)],
        ]),
      });
    };
    window.sonarLodReplace(2);
  });
  await expect(page.locator('#chart')).toHaveAttribute('data-ready', 'true');
  await page.evaluate(() =>
    window.sonarLod.controller.png().then(() => undefined)
  );
}

test('draws coarse rows with whole-source axes, bucket hover and PNG export', async ({
  page,
}) => {
  await open(page);
  const result = await page.evaluate(async () => {
    const png = await window.sonarLod.controller.png();
    const image = new Image();
    const url = URL.createObjectURL(png);
    image.src = url;
    await image.decode();
    URL.revokeObjectURL(url);
    const canvas = document.createElement('canvas');
    canvas.width = image.width;
    canvas.height = image.height;
    const context = canvas.getContext('2d');
    if (context === null) throw new Error('Missing readback context');
    context.drawImage(image, 0, 0);
    const rgba = context.getImageData(0, 0, image.width, image.height).data;
    let red = 0;
    for (let i = 0; i < rgba.length; i += 4) {
      if (rgba[i] > 150 && rgba[i + 1] < 100 && rgba[i + 2] < 100) red += 1;
    }
    return { red, errors: window.sonarLod.state.errors };
  });
  expect(result.red).toBeGreaterThan(30);
  expect(result.errors).toEqual([]);
  const [x, y] = await page.evaluate(() => window.sonarLod.point(1));
  await page.mouse.move(x, y);
  await expect(page.locator('.sonar-tooltip')).toContainText('100000');
  await expect(page.locator('.sonar-tooltip')).toContainText('bucket_count');
});

test('replaces coarse rows with raw rows without resetting the manual viewport', async ({
  page,
}) => {
  await open(page);
  const fullSpan = await page.evaluate(() => {
    const axis = window.sonarLod.state.chrome?.axes.find(
      value => value.id === 'x'
    );
    if (axis === undefined) throw new Error('Missing x axis');
    return axis.scale.max - axis.scale.min;
  });
  await page.locator('canvas').hover();
  await page.mouse.wheel(0, -120);
  await expect
    .poll(() =>
      page.evaluate(
        () => Object.keys(window.sonarLod.state.view?.axes ?? {}).length
      )
    )
    .toBeGreaterThan(0);
  const pending = await page.evaluate(async () => {
    await window.sonarLod.controller.png();
    const axis = window.sonarLod.state.chrome?.axes.find(
      value => value.id === 'x'
    );
    if (axis === undefined) throw new Error('Missing x axis');
    return {
      span: axis.scale.max - axis.scale.min,
      levels: [
        ...(window.sonarLod.model.arena.columns.get('Lod') ?? []),
      ].filter(
        (_level, slot) => window.sonarLod.model.arena.active[slot] === 1
      ),
    };
  });
  expect(pending.span).toBeLessThan(fullSpan);
  expect(pending.levels).toEqual([2, 2, 2]);
  const before = await page.evaluate(
    () =>
      window.sonarLod.state.chrome?.axes.map(axis => [
        axis.id,
        axis.scale.min,
        axis.scale.max,
      ])
  );
  await page.evaluate(async () => {
    window.sonarLodReplace(0);
    await window.sonarLod.controller.png();
  });
  expect(
    await page.evaluate(
      () =>
        window.sonarLod.state.chrome?.axes.map(axis => [
          axis.id,
          axis.scale.min,
          axis.scale.max,
        ])
    )
  ).toEqual(before);
  expect(await page.evaluate(() => window.sonarLod.state.errors)).toEqual([]);
});

test('zooms current geometry throughout a wheel burst and flushes data only after quiet input', async ({
  page,
}) => {
  await open(page);
  const before = await page.evaluate(() => {
    const axis = window.sonarLod.state.chrome?.axes[0];
    if (axis === undefined) throw new Error('Missing axis');
    return {
      syncs:
        window.sonarLod.model.performance.snapshot().stages.sync_upload
          ?.count ?? 0,
      span: axis.scale.max - axis.scale.min,
    };
  });
  await page.locator('canvas').hover();
  const samples = await page.evaluate(async () => {
    const canvas = document.querySelector('canvas');
    const host = document.querySelector('#chart');
    if (canvas === null || host === null) throw new Error('Missing chart');
    const rect = canvas.getBoundingClientRect();
    const values: { active: boolean; syncs: number }[] = [];
    for (let i = 0; i < 8; i += 1) {
      canvas.dispatchEvent(
        new WheelEvent('wheel', {
          bubbles: true,
          cancelable: true,
          clientX: rect.x + rect.width * 0.7,
          clientY: rect.y + rect.height * 0.4,
          deltaY: -30,
        })
      );
      window.sonarLodReplace(0);
      await new Promise(resolve => {
        setTimeout(resolve, 60);
      });
      values.push({
        active: host.hasAttribute('data-sonar-navigating'),
        syncs:
          window.sonarLod.model.performance.snapshot().stages.sync_upload
            ?.count ?? 0,
      });
    }
    return values;
  });
  expect(samples).toEqual(Array(8).fill({ active: true, syncs: before.syncs }));
  const span = await page.evaluate(() => {
    const axis = window.sonarLod.state.chrome?.axes[0];
    if (axis === undefined) throw new Error('Missing axis');
    return axis.scale.max - axis.scale.min;
  });
  expect(span).toBeLessThan(before.span * 0.9);
  await expect(page.locator('#chart')).not.toHaveAttribute(
    'data-sonar-navigating'
  );
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.sonarLod.model.performance.snapshot().stages.sync_upload
            ?.count ?? 0
      )
    )
    .toBe(before.syncs + 1);
  expect(await page.evaluate(() => window.sonarLod.state.errors)).toEqual([]);
});

test('keeps held pointer gestures suspended and releases activity on disposal', async ({
  page,
}) => {
  await open(page);
  await page.locator('canvas').hover();
  await page.mouse.down();
  await page.waitForTimeout(400);
  await expect(page.locator('#chart')).toHaveAttribute(
    'data-sonar-navigating',
    ''
  );
  await page.mouse.up();
  await expect(page.locator('#chart')).not.toHaveAttribute(
    'data-sonar-navigating'
  );
  await page.mouse.down();
  await page.evaluate(() => window.sonarLod.close());
  await expect(page.locator('#chart')).not.toHaveAttribute(
    'data-sonar-navigating'
  );
  await page.mouse.up();
});
