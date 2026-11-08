import { useEffect, useState, type RefObject } from 'react';
import type {
  PerformanceMonitor,
  PerformanceSnapshot,
} from '../model/PerformanceMonitor';

/** Opt-in live measurements; polling and timing are disabled while the HUD is closed. */
export default function BenchmarkHud({
  container,
  monitor,
  enabled = false,
}: {
  container: RefObject<HTMLDivElement>;
  monitor: PerformanceMonitor;
  enabled?: boolean;
}): JSX.Element | null {
  const [visible, setVisible] = useState(false);
  const [metrics, setMetrics] = useState<PerformanceSnapshot>();
  useEffect(() => {
    if (!enabled || !visible) return undefined;
    const profiling = monitor;
    const previous = profiling.enabled;
    profiling.enabled = true;
    profiling.reset();
    const timer = window.setInterval(() => {
      container.current?.dispatchEvent(
        new CustomEvent('sonar:benchmark', {
          detail: { read: setMetrics },
        })
      );
    }, 500);
    return () => {
      window.clearInterval(timer);
      profiling.enabled = previous;
    };
  }, [container, monitor, visible, enabled]);
  if (!enabled) return null;
  return (
    <div className="sonar-benchmark">
      <button
        type="button"
        aria-pressed={visible}
        onClick={() => setVisible(!visible)}
      >
        Performance
      </button>
      {visible && (
        <output aria-label="Sonar performance">
          {metrics === undefined
            ? 'Collecting measurements...'
            : `${metrics.fps.toFixed(1)} completed fps | CPU ${
                metrics.stages.cpu_frame?.mean_ms.toFixed(2) ?? '-'
              } ms | GPU ${
                metrics.gpu_ms_per_frame?.toFixed(2) ?? 'n/a'
              } ms\n` +
              `${Math.round(
                metrics.ingest_rows_per_s
              ).toLocaleString()} rows/s | buffers ${metrics.vram_mb.toFixed(
                1
              )} MiB\n` +
              `input p95 ${
                metrics.stages.input_to_completion?.p95_ms.toFixed(1) ?? '-'
              } ms`}
        </output>
      )}
    </div>
  );
}
