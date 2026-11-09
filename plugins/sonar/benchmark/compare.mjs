import { isDeepStrictEqual } from 'node:util';

/** Reject incomparable runs; gate startup, CPU cost and achieved ingestion throughput. */
export function compare(baseline, candidate, tolerance = 0.2) {
  const defaults = { heap: '2g', max_raw_rows: 100000 };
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
    'heap',
    'max_raw_rows',
  ]) {
    if (
      (baseline.workload[key] ?? defaults[key]) !==
      (candidate.workload[key] ?? defaults[key])
    ) {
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

/** Gate exact hardware workloads; incomplete LOD refinement cannot certify PR13. */
export function assertTargets(result) {
  const { workload, metrics, startup, environment } = result;
  if (
    workload.software ||
    /swiftshader|llvmpipe|software/i.test(JSON.stringify(environment.adapter))
  ) {
    throw new Error('HARDWARE_GPU_REQUIRED: targets cannot pass on software');
  }
  if (
    workload.scenario === 'zoom_lod' &&
    workload.rows === 50000000 &&
    workload.groups === 1 &&
    workload.rate === 1000 &&
    workload.seconds >= 10
  ) {
    const { interaction } = result;
    const levels = interaction?.lod_levels;
    if (
      result.errors?.length !== 0 ||
      metrics.lod?.source_rows !== 50000000 ||
      !Array.isArray(levels) ||
      !levels.includes(0) ||
      !levels.some(level => level > 0) ||
      !Number.isSafeInteger(workload.max_raw_rows) ||
      workload.max_raw_rows < 1 ||
      !Number.isFinite(interaction.raw_max_resident_rows) ||
      interaction.raw_max_resident_rows <= 0 ||
      interaction.raw_max_resident_rows > workload.max_raw_rows ||
      !Number.isFinite(interaction.raf_max_ms) ||
      interaction.raf_max_ms > 1000 / 60 ||
      !Number.isFinite(metrics.fps) ||
      metrics.fps < 60 ||
      levels.some(level => {
        const stats = interaction.lod_by_level?.[level];
        return (
          stats === undefined ||
          !Number.isFinite(stats.frames) ||
          stats.frames < 2 ||
          !Number.isFinite(stats.elapsed_ms) ||
          stats.elapsed_ms <= 0 ||
          (stats.frames * 1000) / stats.elapsed_ms < 60
        );
      })
    ) {
      throw new Error(
        'BENCHMARK_TARGET_FAILED: LOD requires bounded raw refinement, 60 completed fps at every observed level and no rAF gap above 1/60 s'
      );
    }
    return;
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
      'INVALID_TARGET_WORKLOAD: expected 10M/200-group/100k-rate line_by, static 1M scatter or 50M/1-group/1k-rate zoom_lod for >=10 s'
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
