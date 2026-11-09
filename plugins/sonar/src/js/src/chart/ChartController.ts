import { assertNotNull } from '@deephaven/utils';
import type { SonarModel } from '../model/SonarModel';
import { getSharedDevice } from '../render/sharedDevice';
import { WebGpuBackend } from '../render/WebGpuBackend';
import { SonarRenderer, type ChartAxis } from '../render/SonarRenderer';
import type { SonarTheme } from '../render/Backend';
import type { Scalar } from '../render/values';
import type { ChartChrome } from './Axes';
import { axisTicks, colorbarChrome } from './ticks';
import { observeTheme, resolveTheme } from './theme';
import type { BenchmarkRequest } from '../model/PerformanceMonitor';
import { FrameScheduler } from './FrameScheduler';
import { RenderErrors } from './RenderErrors';
import { ChartNavigation } from './ChartNavigation';
import { ChromeLayout } from './ChromeLayout';
import { ChartInteractions, type InteractionChrome } from './ChartInteractions';

export type TickFormatter = (axis: ChartAxis, value: Scalar) => string;

/** Own browser scheduling, input and recovery above the DOM-free renderer boundary. */
export class ChartController {
  private renderer?: SonarRenderer;

  private readonly errors: RenderErrors;

  private backend?: WebGpuBackend;

  private readonly scheduler = new FrameScheduler(() => this.draw());

  private inputAt?: number;

  private readonly cleanup: (() => void)[] = [];

  private releaseDeviceEvents?: () => void;

  private closed = false;

  private themeDirty = true;

  private dataDirty = true;

  private theme?: SonarTheme;

  private width = 0;

  private height = 0;

  private recoveries = 0;

  private generation = 0;

  private chromeSignature = '';

  private readonly navigation: ChartNavigation;

  readonly interactions: ChartInteractions;

  private readonly chromeLayout: ChromeLayout;

  /** Take ownership of one chart surface, not the shared model or GPU device. */
  constructor(
    private readonly element: HTMLDivElement,
    private readonly canvas: HTMLCanvasElement,
    private readonly model: Pick<
      SonarModel,
      'spec' | 'arena' | 'keys' | 'subscribe' | 'performance'
    > &
      Partial<Pick<SonarModel, 'events'>>,
    private format: TickFormatter,
    private readonly publish: (chrome: ChartChrome) => void,
    private readonly onError: (error: Error) => void,
    onVisualError: (error: Error | undefined) => void,
    onInteraction: (chrome: InteractionChrome) => void = () => undefined
  ) {
    model.performance.markStartup('controller_created');
    this.errors = new RenderErrors(error => this.fail(error), onVisualError);
    this.chromeLayout = new ChromeLayout(element, value => {
      if (this.renderer === undefined) return;
      this.renderer.chromeMeasurements = value;
      this.invalidate();
    });
    this.navigation = new ChartNavigation(
      element,
      () => this.renderer,
      () => [this.width, this.height],
      this.invalidate,
      () => {
        if (model.performance.enabled) this.inputAt ??= performance.now();
      },
      model.spec?.options.interactive !== 'static'
    );
    this.interactions = new ChartInteractions(
      element,
      model,
      () => this.renderer,
      () => this.backend,
      this.navigation,
      () => [this.width, this.height],
      () => this.format,
      this.invalidate,
      onInteraction,
      error => this.errors.report(error)
    );
    const observer = new ResizeObserver(entries => {
      const rect = entries[0]?.contentRect;
      if (rect === undefined) return;
      this.width = rect.width;
      this.height = rect.height;
      this.invalidate();
    });
    observer.observe(element);
    this.cleanup.push(() => observer.disconnect());
    this.cleanup.push(
      observeTheme(element, () => {
        this.themeDirty = true;
        this.invalidate();
      })
    );
    this.cleanup.push(
      model.subscribe(state => {
        if (state.status === 'error') {
          this.fail(state.error ?? new Error('MODEL_FAILED'));
        } else if (state.status === 'closed') this.close();
        else {
          this.dataDirty = true;
          this.invalidate();
        }
      })
    );
    element.addEventListener('sonar:benchmark', this.benchmark);
    window.addEventListener('resize', this.invalidate);
    this.cleanup.push(() => {
      element.removeEventListener('sonar:benchmark', this.benchmark);
      window.removeEventListener('resize', this.invalidate);
    });
    this.initialize();
  }

  setFormatter(format: TickFormatter): void {
    this.format = format;
    this.chromeSignature = '';
    this.invalidate();
  }

  /** Acquire the shared device; recover once from loss, guarding late asynchronous work. */
  private async initialize(): Promise<void> {
    this.generation += 1;
    const { generation } = this;
    let backend: WebGpuBackend | undefined;
    try {
      const device = await getSharedDevice(navigator.gpu);
      this.model.performance.markStartup('device_ready');
      if (this.closed || generation !== this.generation) return;
      const context = this.canvas.getContext('webgpu');
      if (context === null) {
        throw new Error('WEBGPU_UNAVAILABLE: canvas context creation failed');
      }
      /** GPU validation/OOM errors must not leave a success-shaped empty canvas. */
      const gpuError = (event: GPUUncapturedErrorEvent): void =>
        this.fail(new Error(`GPU_ERROR: ${event.error.message}`));
      device.addEventListener('uncapturederror', gpuError);
      this.releaseDeviceEvents = () =>
        device.removeEventListener('uncapturederror', gpuError);
      device.lost.then(info => {
        if (this.closed || generation !== this.generation) return;
        this.releaseDeviceEvents?.();
        this.renderer?.dispose();
        this.renderer = undefined;
        this.backend = undefined;
        this.scheduler.reset();
        if (this.recoveries >= 1) {
          this.fail(
            new Error(`DEVICE_LOST: ${info.message}; reopen the figure`)
          );
          return;
        }
        this.recoveries += 1;
        this.dataDirty = true;
        this.chromeSignature = '';
        this.initialize();
      });
      backend = await WebGpuBackend.create(
        device,
        context,
        navigator.gpu.getPreferredCanvasFormat(),
        () => !this.closed && generation === this.generation
      );
      if (this.closed || generation !== this.generation) {
        backend.dispose();
        return;
      }
      assertNotNull(this.model.spec, 'MODEL_NOT_READY: missing spec');
      assertNotNull(this.model.arena, 'MODEL_NOT_READY: missing arena');
      this.renderer = new SonarRenderer(
        this.model.spec,
        this.model.arena,
        this.model.keys,
        backend
      );
      this.backend = backend;
      this.model.performance.markStartup('renderer_ready');
      this.renderer.chromeMeasurements = this.chromeLayout.measurements;
      this.renderer.onSync = changes => this.interactions.sync(changes);
      this.dataDirty = true;
      this.invalidate();
    } catch (error) {
      backend?.dispose();
      if (!this.closed && generation === this.generation) {
        this.fail(error instanceof Error ? error : new Error(String(error)));
      }
    }
  }

  private invalidate = (): void => {
    this.scheduler.invalidate();
  };

  /** Flush deltas before drawing, then update DOM chrome only if its output changed. */
  private draw = (): void => {
    if (
      this.closed ||
      this.renderer === undefined ||
      this.width <= 0 ||
      this.height <= 0
    ) {
      return;
    }
    try {
      const { performance: monitor } = this.model;
      this.backend?.profile(monitor);
      const started = monitor.enabled ? performance.now() : 0;
      if (this.themeDirty || this.theme === undefined) {
        this.theme = resolveTheme(this.element);
        this.themeDirty = false;
      }
      if (this.dataDirty) {
        const syncAt = monitor.enabled ? performance.now() : 0;
        this.renderer.sync();
        monitor.record('sync_upload', performance.now() - syncAt);
        this.dataDirty = false;
      }
      const ratio = window.devicePixelRatio || 1;
      const width = Math.max(1, Math.round(this.width * ratio));
      const height = Math.max(1, Math.round(this.height * ratio));
      if (this.canvas.width !== width) this.canvas.width = width;
      if (this.canvas.height !== height) this.canvas.height = height;
      this.renderer.draw(this.width, this.height, ratio, {
        ...this.theme,
        background: [0, 0, 0, 0],
      });
      const axes = this.renderer.chartAxes().map(axis => ({
        ...axis,
        ticks: axisTicks(axis, this.format),
      }));
      const viewport = this.renderer.viewport(this.width, this.height);
      const colorbars = colorbarChrome(this.renderer, this.format);
      this.interactions.frame(this.theme);
      const signature = JSON.stringify({
        width,
        height,
        viewport,
        theme: this.theme,
        axes: axes.map(axis => [axis.id, axis.side, axis.offset, axis.ticks]),
        colorbars,
      });
      if (signature !== this.chromeSignature) {
        this.chromeSignature = signature;
        this.publish({
          width: this.width,
          height: this.height,
          axes,
          viewport,
          theme: this.theme,
          colorbars,
        });
      }
      monitor.record('cpu_frame', performance.now() - started);
      const { inputAt } = this;
      const { generation: measurement } = monitor;
      monitor.markStartup('first_frame_submitted');
      this.inputAt = undefined;
      assertNotNull(this.backend, 'RENDERER_NOT_READY');
      this.scheduler.submitted(
        this.backend.completed(),
        () => {
          monitor.frame(measurement);
          if (inputAt !== undefined) {
            monitor.record(
              'input_to_completion',
              performance.now() - inputAt,
              measurement
            );
          }
        },
        reason => {
          this.fail(new Error(`GPU_COMPLETION_FAILED: ${String(reason)}`));
        }
      );
      this.errors.clear();
    } catch (error) {
      this.errors.report(error);
    }
  };

  private benchmark = (event: Event): void => {
    if (!this.model.performance.enabled || !(event instanceof CustomEvent)) {
      return;
    }
    const { reset, read } = event.detail as BenchmarkRequest;
    if (reset === true) this.model.performance.reset();
    read(this.model.performance.snapshot(this.backend?.bytes));
  };

  /** Show a terminal, actionable failure and retire browser/GPU resources immediately. */
  private fail(error: Error): void {
    if (this.closed) return;
    this.close();
    this.onError(error);
  }

  /** Cancel late work, observers, input, and this figure's GPU resources exactly once. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.generation += 1;
    this.scheduler.close();
    this.cleanup.forEach(remove => remove());
    this.releaseDeviceEvents?.();
    this.renderer?.dispose();
    this.navigation.close();
    this.chromeLayout.close();
    this.interactions.close();
  }
}
