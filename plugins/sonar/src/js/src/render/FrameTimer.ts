import type { PerformanceMonitor } from '../model/PerformanceMonitor';

/** Optional GPU timestamp readback; the scheduler permits only one frame in flight. */
export class FrameTimer {
  readonly bytes = 32;

  private readonly queries: GPUQuerySet;

  private readonly resolved: GPUBuffer;

  private readonly readback: GPUBuffer;

  private disposed = false;

  private generation = 0;

  /** Allocate fixed profiling resources only on devices with timestamp-query enabled. */
  constructor(
    device: GPUDevice,
    private readonly monitor: PerformanceMonitor
  ) {
    this.queries = device.createQuerySet({ type: 'timestamp', count: 2 });
    this.resolved = device.createBuffer({
      size: 16,
      usage: GPUBufferUsage.QUERY_RESOLVE | GPUBufferUsage.COPY_SRC,
    });
    this.readback = device.createBuffer({
      size: 16,
      usage: GPUBufferUsage.COPY_DST | GPUBufferUsage.MAP_READ,
    });
  }

  /** Bracket only the render pass, not CPU preparation or queued engine updates. */
  writes(): GPURenderPassTimestampWrites {
    return {
      querySet: this.queries,
      beginningOfPassWriteIndex: 0,
      endOfPassWriteIndex: 1,
    };
  }

  /** Resolve into a fixed buffer after the measured pass ends. */
  resolve(encoder: GPUCommandEncoder): void {
    this.generation = this.monitor.generation;
    encoder.resolveQuerySet(this.queries, 0, 2, this.resolved, 0);
    encoder.copyBufferToBuffer(this.resolved, 0, this.readback, 0, 16);
  }

  /** Read completed timestamps without accumulating a readback queue. */
  async completed(): Promise<void> {
    // Mapping already waits for the render pass and timestamp copy to finish.
    await this.readback.mapAsync(GPUMapMode.READ);
    if (this.disposed) return;
    const values = new BigUint64Array(this.readback.getMappedRange());
    this.monitor.record(
      'gpu_frame',
      Number(values[1] - values[0]) / 1e6,
      this.generation
    );
    this.readback.unmap();
  }

  /** Release profiling resources alongside their owning chart. */
  dispose(): void {
    this.disposed = true;
    this.queries.destroy();
    this.resolved.destroy();
    this.readback.destroy();
  }
}
