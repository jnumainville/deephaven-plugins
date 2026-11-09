import { isDeepStrictEqual } from 'node:util';

/** Reject incomparable runs; gate startup, CPU cost and achieved ingestion throughput. */
export function compare(baseline, candidate, tolerance = 0.2) {
  if (baseline.version !== 2 || candidate.version !== 2) {
    throw new Error('INCOMPARABLE_BENCHMARK: expected version 2 measurements');
  }
  if (!Number.isFinite(tolerance) || tolerance < 0 || tolerance >= 1) {
    throw new Error('INVALID_TOLERANCE: expected a fraction in [0, 1)');
  }
  for (const key of [
    'scenario',
    'rows',
    'groups',
    'rate',
    'seconds',
    'software',
    'interval',
  ]) {
    if (baseline.workload[key] !== candidate.workload[key]) {
      throw new Error(`INCOMPARABLE_BENCHMARK: workload ${key} differs`);
    }
  }
  if (!isDeepStrictEqual(baseline.environment, candidate.environment)) {
    throw new Error('INCOMPARABLE_BENCHMARK: browser/adapter/platform differs');
  }
  const changes = [];
  for (const [name, before, after, largerIsWorse] of [
    [
      'first_paint_ms',
      baseline.startup?.first_paint_ms,
      candidate.startup?.first_paint_ms,
      true,
    ],
    [
      'figure_open_to_completed_ms',
      baseline.startup?.figure_open_to_completed_ms,
      candidate.startup?.figure_open_to_completed_ms,
      true,
    ],
    [
      'cpu_ms/frame',
      baseline.metrics.stages.cpu_frame?.mean_ms,
      candidate.metrics.stages.cpu_frame?.mean_ms,
      true,
    ],
    [
      'ingest_rows/s',
      baseline.metrics.ingest_rows_per_s,
      candidate.metrics.ingest_rows_per_s,
      false,
    ],
  ]) {
    if (
      !Number.isFinite(before) ||
      !Number.isFinite(after) ||
      before <= 0 ||
      after < 0 ||
      (!largerIsWorse && after === 0 && candidate.workload.rate > 0)
    ) {
      if (name === 'ingest_rows/s' && candidate.workload.rate === 0) continue;
      throw new Error(`MISSING_BENCHMARK_METRIC: ${name}`);
    }
    const regression = largerIsWorse ? after / before - 1 : 1 - after / before;
    changes.push({
      metric: name,
      baseline: before,
      candidate: after,
      regression,
      passed: largerIsWorse
        ? after <= before * (1 + tolerance)
        : after >= before * (1 - tolerance),
    });
  }

  return { passed: changes.every(change => change.passed), tolerance, changes };
}

/** Gate exact PR4 workloads; smaller or software runs cannot certify hardware targets. */
export function assertTargets(result) {
  const { workload, metrics, startup, environment } = result;
  if (
    workload.software ||
    /swiftshader|llvmpipe|software/i.test(JSON.stringify(environment.adapter))
  ) {
    throw new Error('HARDWARE_GPU_REQUIRED: targets cannot pass on software');
  }
  if (
    workload.scenario === 'scatter_1m' &&
    workload.rows === 1000000 &&
    workload.groups === 1 &&
    workload.rate === 0
  ) {
    if (
      !Number.isFinite(startup.figure_open_to_completed_ms) ||
      startup.figure_open_to_completed_ms < 0 ||
      startup.figure_open_to_completed_ms >= 500
    ) {
      throw new Error(
        'BENCHMARK_TARGET_FAILED: scatter first paint must be below 500 ms'
      );
    }
    return;
  }
  if (
    workload.scenario !== 'line_by' ||
    workload.rows !== 10000000 ||
    workload.groups !== 200 ||
    workload.rate !== 100000
  ) {
    throw new Error(
      'INVALID_TARGET_WORKLOAD: expected 10M/200-group/100k-rate line_by or static 1M scatter'
    );
  }
  const cpu = metrics.stages.cpu_frame?.mean_ms;
  if (
    !Number.isFinite(metrics.fps) ||
    metrics.fps < 60 ||
    !Number.isFinite(cpu) ||
    cpu < 0 ||
    cpu > 4 ||
    !Number.isFinite(metrics.ingest_rows_per_s) ||
    metrics.ingest_rows_per_s < 100000
  ) {
    throw new Error(
      'BENCHMARK_TARGET_FAILED: requires 60 fps, CPU <= 4 ms and ingestion >= 100k rows/s'
    );
  }
}
