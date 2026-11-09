/** @jest-environment node */
import { PerformanceMonitor } from '../model/PerformanceMonitor';

it('keeps timing disabled by default and reports missing measurements explicitly', () => {
  const monitor = new PerformanceMonitor();
  monitor.record('cpu_frame', 20);
  monitor.ingested(100);
  monitor.frame();
  expect(monitor.snapshot().completed_frames).toBe(0);
  expect(monitor.snapshot().first_paint_ms).toBeNull();
  monitor.enabled = true;
  monitor.record('cpu_frame', 2);
  monitor.record('cpu_frame', 4);
  monitor.record('gpu_frame', 1);
  monitor.ingested(100);
  monitor.frame();
  const data = monitor.snapshot(1048576);
  expect(data.completed_frames).toBe(1);
  expect(data.ingest_rows).toBe(100);
  expect(data.vram_mb).toBe(1);
  expect(data.stages.cpu_frame.mean_ms).toBe(3);
  expect(data.gpu_ms_per_frame).toBe(1);
  monitor.reset();
  expect(monitor.snapshot().ingest_rows).toBe(0);
  expect(monitor.snapshot().stages).toEqual({});
  expect(monitor.snapshot().first_paint_ms).toBeNull();
});

it('retains startup latency only when enabled before first completion', () => {
  const monitor = new PerformanceMonitor();
  monitor.enabled = true;
  monitor.frame();
  const first = monitor.snapshot().first_paint_ms;
  expect(first).not.toBeNull();
  const { generation } = monitor;
  monitor.reset();
  monitor.frame(generation);
  monitor.record('gpu_frame', 5, generation);
  expect(monitor.snapshot().completed_frames).toBe(0);
  expect(monitor.snapshot().stages).toEqual({});
  expect(monitor.snapshot().first_paint_ms).toBe(first);
  monitor.frame();
  expect(monitor.snapshot().completed_frames).toBe(1);
});

it('records independent first-occurrence startup milestones and retains them on reset', () => {
  const monitor = new PerformanceMonitor();
  monitor.markStartup('disabled');
  monitor.enabled = true;
  monitor.markStartup('marks_subscribe');
  const first = monitor.snapshot().startup_ms.marks_subscribe;
  expect(first).toBeGreaterThanOrEqual(0);
  monitor.markStartup('marks_subscribe');
  expect(monitor.snapshot().startup_ms).toEqual({ marks_subscribe: first });
  const snapshot = monitor.snapshot();
  snapshot.startup_ms.marks_subscribe = -1;
  monitor.frame();
  monitor.markStartup('too_late');
  monitor.reset();
  expect(monitor.snapshot().startup_ms).toEqual({
    marks_subscribe: first,
    first_frame_completed: expect.any(Number),
  });
  expect(monitor.snapshot().first_paint_ms).not.toBeNull();
});
