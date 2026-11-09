import { chromium } from '@playwright/test';
import { spawn } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { resolve, dirname } from 'node:path';
import { parseArgs } from 'node:util';
import { cpus } from 'node:os';
import { createHash } from 'node:crypto';
import { compare, assertTargets } from './compare.mjs';

const directory = dirname(fileURLToPath(import.meta.url));
const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    scenario: { type: 'string', default: 'line_by' },
    rows: { type: 'string', default: '1000000' },
    groups: { type: 'string' },
    rate: { type: 'string' },
    seconds: { type: 'string', default: '10' },
    interval: { type: 'string', default: '1000' },
    'startup-timeout': { type: 'string', default: '180' },
    port: { type: 'string', default: '10025' },
    software: { type: 'boolean', default: false },
    headed: { type: 'boolean', default: false },
    output: { type: 'string' },
    'cpu-profile': { type: 'string' },
    baseline: { type: 'string' },
    compare: { type: 'boolean', default: false },
    'assert-targets': { type: 'boolean', default: false },
  },
});

/** Read persisted JSON without accepting empty or missing result files as a baseline. */
async function load(path) {
  return JSON.parse(await readFile(path, 'utf8'));
}

/** Start an owned server, waiting for figure construction rather than just an open port. */
function startServer(workload) {
  const child = spawn(
    'python',
    [
      resolve(directory, 'server.py'),
      '--scenario',
      workload.scenario,
      '--rows',
      String(workload.rows),
      '--groups',
      String(workload.groups),
      '--rate',
      String(workload.rate),
      '--port',
      values.port,
    ],
    { stdio: ['ignore', 'pipe', 'pipe'] }
  );
  let output = '';
  const ready = new Promise((accept, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`SERVER_TIMEOUT: ${output}`)),
      180000
    );
    child.on('error', error => {
      clearTimeout(timer);
      reject(error);
    });
    child.on('exit', code => {
      clearTimeout(timer);
      reject(new Error(`SERVER_EXIT ${code}: ${output}`));
    });
    /** Retain bounded diagnostics while recognizing readiness split across stream chunks. */
    const read = chunk => {
      output = (output + chunk.toString()).slice(-16000);
      if (output.includes('SONAR_BENCHMARK_READY')) {
        const marker = output.match(/SONAR_BENCHMARK_READY (\{[^\n]+\})/);
        if (marker) {
          clearTimeout(timer);
          accept(JSON.parse(marker[1]));
        }
      }
    };
    child.stdout.on('data', read);
    child.stderr.on('data', read);
  });
  return { child, ready };
}

/** Read one chart's opt-in counters through its narrow DOM benchmark event. */
async function metrics(chart, reset = false) {
  return chart.evaluate(
    (element, clear) =>
      new Promise((accept, reject) => {
        const timer = setTimeout(
          () => reject(new Error('BENCHMARK_METRICS_UNAVAILABLE')),
          2000
        );
        element.dispatchEvent(
          new CustomEvent('sonar:benchmark', {
            detail: {
              reset: clear,
              read: value => {
                clearTimeout(timer);
                accept(value);
              },
            },
          })
        );
      }),
    reset
  );
}

/** Measure actual installed-widget transport, GPU-completed frames and concurrent wheel input. */
async function run() {
  if (values.compare) {
    if (positionals.length !== 2)
      throw new Error('Expected --compare baseline.json candidate.json');
    const result = compare(
      await load(positionals[0]),
      await load(positionals[1])
    );
    console.log(JSON.stringify(result, null, 2));
    if (!result.passed) process.exitCode = 1;
    return;
  }
  const workload = {
    scenario: values.scenario,
    rows: Number(values.rows),
    groups: Number(
      values.groups ?? (values.scenario === 'scatter_1m' ? '1' : '20')
    ),
    rate: Number(
      values.rate ?? (values.scenario === 'scatter_1m' ? '0' : '10000')
    ),
    seconds: Number(values.seconds),
    software: values.software,
    interval: Number(values.interval),
  };
  if (
    ![
      workload.rows,
      workload.groups,
      workload.rate,
      workload.seconds,
      workload.interval,
      Number(values.port),
      Number(values['startup-timeout']),
    ].every(Number.isSafeInteger) ||
    workload.rows <= 0 ||
    workload.groups <= 0 ||
    workload.rate < 0 ||
    workload.seconds <= 0 ||
    workload.interval <= 0 ||
    Number(values.port) < 1 ||
    Number(values.port) > 65535 ||
    Number(values['startup-timeout']) <= 0
  ) {
    throw new Error(
      'INVALID_WORKLOAD: expected positive integer rows/groups/seconds and nonnegative rate'
    );
  }
  const browser = await chromium.launch({
    headless: !values.headed,
    args: values.software
      ? [
          '--enable-unsafe-webgpu',
          '--enable-unsafe-swiftshader',
          '--use-angle=swiftshader',
        ]
      : ['--enable-unsafe-webgpu'],
  });
  let server;
  try {
    const page = await browser.newPage({
      viewport: { width: 1280, height: 800 },
    });
    const failures = [];
    page.on('pageerror', error => failures.push(error.message));
    server = startServer(workload);
    const engine = await server.ready;
    console.log('Benchmark engine and figure ready');
    await page.goto(
      `http://127.0.0.1:${values.port}/ide/?sonarBenchmark=1&sonarBenchmarkInterval=${workload.interval}`
    );
    const input = page.locator('.console-input textarea');
    await input.waitFor({ timeout: 60000 });
    console.log('Benchmark IDE ready');
    const adapter = await page.evaluate(async () => {
      const gpu = await navigator.gpu?.requestAdapter({
        powerPreference: 'high-performance',
      });
      if (!gpu) throw new Error('WEBGPU_UNAVAILABLE');
      return {
        vendor: gpu.info.vendor,
        architecture: gpu.info.architecture,
        device: gpu.info.device,
        description: gpu.info.description,
      };
    });
    if (
      !values.software &&
      /swiftshader|llvmpipe|software/i.test(JSON.stringify(adapter))
    ) {
      throw new Error(
        'HARDWARE_GPU_REQUIRED: use --software for a labeled software run, not hardware acceptance'
      );
    }
    const profiler = values['cpu-profile']
      ? await page.context().newCDPSession(page)
      : undefined;
    if (profiler) {
      await profiler.send('Profiler.enable');
      await profiler.send('Profiler.start');
    }
    const opened = Date.now();
    await input.fill('sonar_benchmark = benchmark_figure');
    await input.dispatchEvent('keydown', {
      key: 'Enter',
      code: 'Enter',
      keyCode: 13,
      which: 13,
      bubbles: true,
    });
    const chart = page.locator('[data-testid="sonar-chart"]').last();
    await chart
      .locator('.sonar-axes')
      .waitFor({ timeout: Number(values['startup-timeout']) * 1000 })
      .catch(async error => {
        console.error(await page.locator('body').innerText());
        throw error;
      });
    console.log('Benchmark axes drawn');
    await page.waitForFunction(
      () => {
        const element = document.querySelector('[data-testid="sonar-chart"]');
        let completed = false;
        element?.dispatchEvent(
          new CustomEvent('sonar:benchmark', {
            detail: {
              read: data => {
                completed = data.completed_frames > 0;
              },
            },
          })
        );
        return completed;
      },
      null,
      { timeout: Number(values['startup-timeout']) * 1000 }
    );
    const startup = await metrics(chart);
    startup.figure_open_to_completed_ms = Date.now() - opened;
    if (profiler) {
      const { profile } = await profiler.send('Profiler.stop');
      await writeFile(values['cpu-profile'], JSON.stringify(profile));
      await profiler.detach();
    }
    await metrics(chart, true);
    const interaction = await chart.evaluate(
      (element, { seconds, scenario }) =>
        new Promise(accept => {
          const start = performance.now();
          let previous = start;
          let frames = 0;
          const gaps = [];
          const longTasks = [];
          let followingFrames = 0;
          let pausedFrames = 0;
          let resumes = 0;
          let resumedPhase = -1;
          const streaming = ['streaming_tick', 'calendar_tick'].includes(scenario);
          const observer = new PerformanceObserver(entries => {
            for (const entry of entries.getEntries())
              longTasks.push(entry.duration);
          });
          observer.observe({ type: 'longtask' });
          const bounds = element.getBoundingClientRect();
          /** Generate input in the browser, avoiding a Playwright round trip per frame. */
          const step = now => {
            frames += 1;
            gaps.push(now - previous);
            previous = now;
            const elapsed = now - start;
            const phase = Math.floor(elapsed / 1000);
            const direction = phase % 2 === 0 ? -1 : 1;
            const followingPhase = streaming && elapsed % 1000 < 500;
            if (followingPhase) {
              const button = element.querySelector('[data-testid="toolbar-follow"]');
              if (resumedPhase !== phase && button?.getAttribute('aria-pressed') === 'false') {
                resumedPhase = phase;
                button.click();
                resumes += 1;
              }
            } else element.querySelector('canvas').dispatchEvent(
              new WheelEvent('wheel', {
                bubbles: true,
                cancelable: true,
                clientX: bounds.x + bounds.width / 2,
                clientY: bounds.y + bounds.height / 2,
                deltaY: direction * 12,
              })
            );
            if (streaming) {
              const button = element.querySelector('[data-testid="toolbar-follow"]');
              if (button?.getAttribute('aria-pressed') === 'true') followingFrames += 1;
              else pausedFrames += 1;
            }
            if (scenario === 'hover_legend') {
              element.querySelector('canvas').dispatchEvent(new PointerEvent('pointermove', {
                bubbles: true, pointerId: 1,
                clientX: bounds.x + 100 + (bounds.width - 300) * ((elapsed % 1000) / 1000),
                clientY: bounds.y + bounds.height / 2,
              }));
            }
            if (elapsed < seconds * 1000) requestAnimationFrame(step);
            else {
              observer.disconnect();
              gaps.sort((a, b) => a - b);
              accept({
                raf_fps: (frames * 1000) / elapsed,
                raf_p95_ms: gaps[Math.floor(gaps.length * 0.95)],
                raf_max_ms: Math.max(...gaps),
                long_tasks: longTasks.length,
                longest_task_ms: longTasks.length ? Math.max(...longTasks) : 0,
                ...(streaming ? {
                  following_frames: followingFrames,
                  paused_frames: pausedFrames,
                  resumes,
                } : {}),
              });
            }
          };
          requestAnimationFrame(step);
        }),
      { seconds: workload.seconds, scenario: workload.scenario }
    );
    const result = {
      version: 2,
      timestamp: new Date().toISOString(),
      workload,
      implementation: {
        plugin_version: engine.plugin_version,
        local_bundle_sha256: createHash('sha256')
          .update(
            await readFile(resolve(directory, '../src/js/dist/bundle/index.js'))
          )
          .digest('hex'),
      },
      environment: {
        headed: values.headed,
        platform: process.platform,
        arch: process.arch,
        browser: browser.version(),
        cpu_model: cpus()[0].model,
        logical_cpus: cpus().length,
        server_version: engine.server_version,
        engine_cycle_ms: engine.engine_cycle_ms,
        chart: await chart.evaluate(element => {
          const bounds = element.getBoundingClientRect();
          return {
            width: bounds.width,
            height: bounds.height,
            pixel_ratio: devicePixelRatio,
          };
        }),
        adapter,
      },
      startup,
      interaction,
      metrics: await metrics(chart),
      errors: failures,
    };
    const output =
      values.output ??
      resolve(directory, 'results', `${workload.scenario}-${Date.now()}.json`);
    await mkdir(dirname(resolve(output)), { recursive: true });
    await writeFile(output, `${JSON.stringify(result, null, 2)}\n`);
    console.log(JSON.stringify(result, null, 2));
    console.log(`Result: ${output}`);
    if (failures.length || (await chart.locator('[role="alert"]').count()))
      throw new Error('BENCHMARK_RENDER_FAILED');
    if (values.baseline) {
      const comparison = compare(await load(values.baseline), result);
      console.log(JSON.stringify(comparison, null, 2));
      if (!comparison.passed) throw new Error('BENCHMARK_REGRESSION');
    }
    if (values['assert-targets']) {
      assertTargets(result);
    }
  } finally {
    try {
      await browser.close();
    } finally {
      if (
        server &&
        server.child.pid !== undefined &&
        server.child.exitCode === null &&
        server.child.signalCode === null
      ) {
        const exited = new Promise(accept => server.child.once('exit', accept));
        const timer = setTimeout(() => server.child.kill('SIGKILL'), 5000);
        server.child.kill('SIGTERM');
        await exited;
        clearTimeout(timer);
      }
    }
  }
}

run().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
