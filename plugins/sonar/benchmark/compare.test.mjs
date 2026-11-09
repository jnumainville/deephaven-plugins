import { test } from 'node:test';
import assert from 'node:assert/strict';
import { compare, assertTargets } from './compare.mjs';

/** Produce comparable recorded metrics, not a fabricated hardware performance baseline. */
function result(cpu = 2, ingest = 10000) {
  return {
    version: 2,
    workload: {
      scenario: 'line_by',
      rows: 1000000,
      groups: 20,
      rate: 10000,
      seconds: 10,
      software: true,
      interval: 1000,
    },
    environment: { adapter: 'software' },
    startup: { first_paint_ms: 100, figure_open_to_completed_ms: 150 },
    metrics: {
      stages: { cpu_frame: { mean_ms: cpu } },
      ingest_rows_per_s: ingest,
    },
  };
}

test('gates 20% CPU and ingestion regressions in the correct directions', () => {
  assert.equal(compare(result(), result(2.39, 8100)).passed, true);
  assert.equal(compare(result(), result(2.4, 8000)).passed, true);
  assert.equal(compare(result(), result(2.5)).passed, false);
  assert.equal(compare(result(), result(1, 7900)).passed, false);
});

test('gates both startup boundaries at the exact tolerance and rejects missing timings', () => {
  for (const metric of ['first_paint_ms', 'figure_open_to_completed_ms']) {
    const baseline = result();
    const candidate = result();
    candidate.startup[metric] = baseline.startup[metric] * 1.2;
    assert.equal(compare(baseline, candidate).passed, true);
    candidate.startup[metric] += 0.01;
    assert.equal(compare(baseline, candidate).passed, false);
    for (const value of [null, undefined, NaN, -1]) {
      candidate.startup[metric] = value;
      assert.throws(
        () => compare(baseline, candidate),
        /MISSING_BENCHMARK_METRIC/
      );
    }
  }
});

test('rejects missing measurements and incomparable workloads/environments', () => {
  assert.throws(
    () =>
      compare(result(), { ...result(), environment: { adapter: 'different' } }),
    /INCOMPARABLE/
  );
  assert.throws(
    () =>
      compare(result(), {
        ...result(),
        workload: { ...result().workload, rows: 20 },
      }),
    /INCOMPARABLE/
  );
  assert.throws(() => compare(result(), result(0, 0)), /MISSING/);
  assert.throws(
    () => compare({ ...result(), version: 1 }, result()),
    /INCOMPARABLE/
  );
  assert.throws(() => compare(result(), result(), -1), /INVALID_TOLERANCE/);
  const staticResult = {
    ...result(),
    workload: { ...result().workload, rate: 0 },
  };
  assert.equal(compare(staticResult, staticResult).passed, true);
});

test('absolute hardware gates reject proxy workloads and exact threshold failures', () => {
  const native = {
    ...result(),
    environment: { adapter: { vendor: 'apple', architecture: 'metal-3' } },
    workload: {
      ...result().workload,
      rows: 10000000,
      groups: 200,
      rate: 100000,
      software: false,
    },
    metrics: { ...result(4, 100000).metrics, fps: 60 },
  };
  assert.doesNotThrow(() => assertTargets(native));
  assert.throws(
    () =>
      assertTargets({
        ...native,
        metrics: {
          ...native.metrics,
          stages: { cpu_frame: { mean_ms: 4.01 } },
        },
      }),
    /TARGET_FAILED/
  );
  assert.throws(
    () =>
      assertTargets({ ...native, metrics: { ...native.metrics, fps: 59.99 } }),
    /TARGET_FAILED/
  );
  assert.throws(
    () =>
      assertTargets({
        ...native,
        metrics: { ...native.metrics, ingest_rows_per_s: 99999 },
      }),
    /TARGET_FAILED/
  );
  assert.throws(
    () =>
      assertTargets({
        ...native,
        workload: { ...native.workload, rows: 1000000 },
      }),
    /INVALID_TARGET_WORKLOAD/
  );
  assert.throws(
    () =>
      assertTargets({
        ...native,
        workload: { ...native.workload, software: true },
      }),
    /HARDWARE_GPU_REQUIRED/
  );
  const scatter = {
    ...native,
    workload: {
      ...native.workload,
      scenario: 'scatter_1m',
      rows: 1000000,
      groups: 1,
      rate: 0,
    },
    startup: { figure_open_to_completed_ms: 499 },
  };
  assert.doesNotThrow(() => assertTargets(scatter));
  assert.throws(
    () =>
      assertTargets({
        ...scatter,
        startup: { figure_open_to_completed_ms: 500 },
      }),
    /TARGET_FAILED/
  );
});

test('compares heap and raw budgets while accepting historical default workloads', () => {
  const baseline = result();
  const candidate = result();
  candidate.workload.heap = '2g';
  candidate.workload.max_raw_rows = 100000;
  assert.equal(compare(baseline, candidate).passed, true);
  candidate.workload.max_raw_rows = 5000;
  assert.throws(() => compare(baseline, candidate), /INCOMPARABLE/);
  candidate.workload.max_raw_rows = 100000;
  candidate.workload.heap = '24g';
  assert.throws(() => compare(baseline, candidate), /INCOMPARABLE/);
});

test('LOD certification rejects coarse-only runs, raw overflow and transition stalls', () => {
  const native = {
    ...result(),
    environment: { adapter: { vendor: 'apple', architecture: 'metal-3' } },
    workload: {
      ...result().workload,
      scenario: 'zoom_lod',
      rows: 50000000,
      groups: 1,
      rate: 1000,
      software: false,
      max_raw_rows: 5000,
    },
    errors: [],
    metrics: { ...result().metrics, fps: 60, lod: { source_rows: 50000000 } },
    interaction: {
      lod_levels: [0, 2],
      raw_max_resident_rows: 5000,
      raf_max_ms: 1000 / 60,
      lod_by_level: {
        0: { frames: 60, elapsed_ms: 1000 },
        2: { frames: 120, elapsed_ms: 2000 },
      },
    },
  };
  assert.doesNotThrow(() => assertTargets(native));
  for (const interaction of [
    { ...native.interaction, lod_levels: [2] },
    { ...native.interaction, raw_max_resident_rows: 5001 },
    { ...native.interaction, raf_max_ms: 1000 / 60 + 0.01 },
    {
      ...native.interaction,
      lod_by_level: {
        0: { frames: 59, elapsed_ms: 1000 },
        2: { frames: 120, elapsed_ms: 2000 },
      },
    },
    { ...native.interaction, lod_by_level: {} },
  ]) {
    assert.throws(
      () => assertTargets({ ...native, interaction }),
      /TARGET_FAILED/
    );
  }
  assert.throws(
    () =>
      assertTargets({
        ...native,
        workload: { ...native.workload, rows: 5000000 },
      }),
    /INVALID_TARGET_WORKLOAD/
  );
  assert.throws(
    () => assertTargets({ ...native, errors: ['failed export'] }),
    /TARGET_FAILED/
  );
});
