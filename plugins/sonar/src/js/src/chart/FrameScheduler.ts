/** Coalesce browser invalidations while allowing only one GPU-completed frame in flight. */
export class FrameScheduler {
  private frame?: number;

  private busy = false;

  private requested = false;

  private generation = 0;

  private closed = false;

  /** Bind scheduling to one chart's draw callback, independent of data ownership. */
  constructor(private readonly draw: () => void) {}

  /** Retain the latest invalidation rather than queuing stale GPU work. */
  invalidate(): void {
    this.requested = true;
    if (this.closed || this.busy || this.frame !== undefined) return;
    this.frame = requestAnimationFrame(() => {
      this.frame = undefined;
      this.requested = false;
      this.draw();
    });
  }

  /** Release the next frame only after GPU completion; ignore stale recoveries/unmounts. */
  submitted(
    work: Promise<void>,
    completed: () => void,
    failed: (reason: unknown) => void
  ): void {
    this.busy = true;
    const { generation } = this;
    work.then(
      () => {
        if (this.closed || generation !== this.generation) return;
        this.busy = false;
        completed();
        if (this.requested) this.invalidate();
      },
      reason => {
        if (!this.closed && generation === this.generation) failed(reason);
      }
    );
  }

  /** Retire callbacks from a lost device and cancel its pending browser frame. */
  reset(): void {
    this.generation += 1;
    this.busy = false;
    if (this.frame !== undefined) cancelAnimationFrame(this.frame);
    this.frame = undefined;
  }

  /** Stop scheduling and invalidate late asynchronous completion callbacks. */
  close(): void {
    this.closed = true;
    this.reset();
  }
}
