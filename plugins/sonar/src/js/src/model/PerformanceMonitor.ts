/** Portable benchmark metrics; null explicitly marks an unimplemented measurement. */
export interface PerformanceSnapshot {
  elapsed_ms: number;
  completed_frames: number;
  fps: number;
  ingest_rows: number;
  ingest_rows_per_s: number;
  first_paint_ms: number | null;
  startup_ms: Record<string, number>;
  vram_mb: number;
  gpu_ms_per_frame: number | null;
  pick_ms: number | null;
  lod?: {
    resident_rows: number;
    source_rows: number;
    levels: readonly number[];
  };
  stages: Record<
    string,
    { count: number; mean_ms: number; p95_ms: number; max_ms: number }
  >;
}

/** Opt-in benchmark control; exposes measurements, not mutable model internals. */
export interface BenchmarkRequest {
  reset?: boolean;
  read: (snapshot: PerformanceSnapshot) => void;
}

/** Bounded timing samples for an opt-in benchmark/HUD, never a per-row callback. */
export class PerformanceMonitor {
  enabled = false;

  generation = 0;

  private readonly opened = performance.now();

  private started = this.opened;

  private samples = new Map<string, number[]>();

  private totals = new Map<
    string,
    { count: number; sum: number; max: number }
  >();

  private completed = 0;

  private rows = 0;

  private firstPaint: number | null = null;

  private painted = false;

  private readonly startup: Record<string, number> = {};

  /** Timestamp the first occurrence of a startup boundary relative to model creation. */
  markStartup(stage: string): void {
    if (!this.enabled || this.painted || stage in this.startup) return;
    this.startup[stage] = performance.now() - this.opened;
  }

  /** Clear measurement-window counters, retaining the original first-data-frame latency. */
  reset(): void {
    this.started = performance.now();
    this.generation += 1;
    this.samples.clear();
    this.totals.clear();
    this.completed = 0;
    this.rows = 0;
  }

  /** Record stage cost with bounded percentile storage and exact aggregate totals. */
  record(
    stage: string,
    milliseconds: number,
    generation = this.generation
  ): void {
    if (!this.enabled || generation !== this.generation) return;
    const total = this.totals.get(stage) ?? { count: 0, sum: 0, max: 0 };
    total.count += 1;
    total.sum += milliseconds;
    total.max = Math.max(total.max, milliseconds);
    this.totals.set(stage, total);
    const values = this.samples.get(stage) ?? [];
    if (values.length < 4096) values.push(milliseconds);
    else values[(total.count - 1) % values.length] = milliseconds;
    this.samples.set(stage, values);
  }

  /** Count applied non-snapshot rows, independent of how often the renderer draws. */
  ingested(count: number): void {
    if (this.enabled) this.rows += count;
  }

  /** Count GPU-completed frames rather than an unconstrained command queue. */
  frame(generation = this.generation): void {
    if (!this.painted) {
      this.markStartup('first_frame_completed');
      this.painted = true;
      if (this.enabled) this.firstPaint = performance.now() - this.opened;
    }
    if (this.enabled && generation === this.generation) this.completed += 1;
  }

  /** Return portable JSON; unavailable GPU timestamps/picking remain explicitly null. */
  snapshot(vramBytes = 0): PerformanceSnapshot {
    const elapsed = Math.max(1, performance.now() - this.started);
    const stages = Object.fromEntries(
      [...this.totals].map(([stage, total]) => {
        const sorted = [...(this.samples.get(stage) ?? [])].sort(
          (a, b) => a - b
        );
        return [
          stage,
          {
            count: total.count,
            mean_ms: total.sum / total.count,
            p95_ms:
              sorted[
                Math.min(sorted.length - 1, Math.floor(sorted.length * 0.95))
              ],
            max_ms: total.max,
          },
        ];
      })
    );
    return {
      elapsed_ms: elapsed,
      completed_frames: this.completed,
      fps: (this.completed * 1000) / elapsed,
      ingest_rows: this.rows,
      ingest_rows_per_s: (this.rows * 1000) / elapsed,
      first_paint_ms: this.firstPaint,
      startup_ms: { ...this.startup },
      vram_mb: vramBytes / 1048576,
      gpu_ms_per_frame: stages.gpu_frame?.mean_ms ?? null,
      pick_ms: stages.gpu_pick?.mean_ms ?? null,
      stages,
    };
  }
}
