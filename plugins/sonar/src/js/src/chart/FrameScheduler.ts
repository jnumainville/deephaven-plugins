/** Coalesce browser invalidations while allowing only one GPU-completed frame in flight. */
export class FrameScheduler {
  private frame?: number;

  private busy = false;

  private drawing = false;

  private requested = false;

  private generation = 0;

  private closed = false;

  private lastFrame = -Infinity;

  private timer?: ReturnType<typeof setTimeout>;

  /** Bind scheduling to one chart's draw callback, independent of data ownership. */
  constructor(
    private readonly draw: () => void,
    private readonly interval = 0
  ) {}

  /** Retain the latest invalidation rather than queuing stale GPU work. */
  invalidate(): void {
    this.requested = true;
    if (
      this.closed ||
      this.busy ||
      this.drawing ||
      this.frame !== undefined ||
      this.timer !== undefined
    ) {
      return;
    }
    const remaining = this.interval - (performance.now() - this.lastFrame);
    if (remaining > 0) {
      this.timer = setTimeout(
        () => {
          this.timer = undefined;
          this.invalidate();
        },
        Math.min(2147483647, Math.ceil(remaining))
      );
      return;
    }
    this.frame = requestAnimationFrame(() => {
      this.frame = undefined;
      this.requested = false;
      this.lastFrame = performance.now();
      // Invalidations raised while drawing wait for this frame's GPU completion.
      this.drawing = true;
      try {
        this.draw();
      } finally {
        this.drawing = false;
      }
      if (this.requested && !this.busy) this.invalidate();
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
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
  }

  /** Stop scheduling and invalidate late asynchronous completion callbacks. */
  close(): void {
    this.closed = true;
    this.reset();
  }
}
