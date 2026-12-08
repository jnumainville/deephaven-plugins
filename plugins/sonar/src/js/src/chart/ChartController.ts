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
import { ChartViewControls } from './ChartViewControls';
import { renderCadence } from './RenderCadence';
import type { ViewState } from './ViewState';
import { exportPng } from './exportPng';
import { lodChoices } from '../render/LodSelection';
import { parseLink } from '../link/LinkBus';
import { ChartLink } from './ChartLink';
import { ChartViewSync } from './ChartViewSync';

export type TickFormatter = (axis: ChartAxis, value: Scalar) => string;

/** Own browser scheduling, input and recovery above the DOM-free renderer boundary. */
export class ChartController {
  private renderer?: SonarRenderer;

  private readonly errors: RenderErrors;

  private backend?: WebGpuBackend;

  private readonly scheduler: FrameScheduler;

  private tickTimer?: ReturnType<typeof setTimeout>;

  private lastTick = -Infinity;

  readonly controls: ChartViewControls;

  private captures: {
    resolve: (value: string) => void;
    reject: (error: Error) => void;
  }[] = [];

  private inputAt?: number;

  private readonly cleanup: (() => void)[] = [];

  private releaseDeviceEvents?: () => void;

  private closed = false;

  private themeDirty = true;

  private dataDirty = true;

  private restorePending = true;

  private theme?: SonarTheme;

  private width = 0;

  private height = 0;

  private recoveries = 0;

  private generation = 0;

  private chromeSignature = '';

  private readonly tickContext = document
    .createElement('canvas')
    .getContext('2d');

  private readonly navigation: ChartNavigation;

  readonly interactions: ChartInteractions;

  private readonly viewSync: ChartViewSync;

  private readonly chromeLayout: ChromeLayout;

  private readonly link?: ChartLink;

  /** Take ownership of one chart surface, not the shared model or GPU device. */
  constructor(
    private readonly element: HTMLDivElement,
    private readonly canvas: HTMLCanvasElement,
    private readonly model: Pick<
      SonarModel,
      'spec' | 'arena' | 'keys' | 'subscribe' | 'performance'
    > &
      Partial<
        Pick<
          SonarModel,
          | 'events'
          | 'updateLod'
          | 'setLodNavigating'
          | 'subscribeLod'
          | 'lodReady'
          | 'onViewAction'
          | 'sendViewChange'
          | 'controlled'
        >
      >,
    private format: TickFormatter,
    private readonly publish: (chrome: ChartChrome) => void,
    private readonly onError: (error: Error) => void,
    onVisualError: (error: Error | undefined) => void,
    onInteraction: (chrome: InteractionChrome) => void = () => undefined,
    savedView?: ViewState,
    saveView: (view: ViewState) => void = () => undefined
  ) {
    const cadence = renderCadence(model.spec?.options ?? {});
    this.scheduler = new FrameScheduler(() => this.draw(), cadence.frame);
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
      model.spec?.options.interactive !== 'static',
      () => this.controls.changed(),
      (box, complete, mode) => this.controls.box(box, complete, mode),
      point => this.controls.doubleClick(point),
      model.spec?.options.interactive === undefined ||
        model.spec.options.interactive === 'full',
      active => {
        this.element.toggleAttribute('data-sonar-navigating', active);
        if (!active && !this.closed && this.renderer !== undefined) {
          model.updateLod?.(lodChoices(this.renderer, this.width, this.height));
        }
        model.setLodNavigating?.(active);
        this.invalidate();
      }
    );
    const linkOptions = parseLink(model.spec?.options.link);
    if (linkOptions !== undefined) {
      this.link = new ChartLink(
        linkOptions,
        model.spec?.panes.map(pane => pane.id) ?? [],
        () => this.renderer,
        this.invalidate,
        () => this.controls.changed(true, false)
      );
    }
    this.controls = new ChartViewControls(
      element,
      model,
      () => this.renderer,
      this.navigation,
      (data = false) => {
        this.dataDirty ||= data;
        this.invalidate();
      },
      error => this.errors.report(error),
      view => {
        saveView(view);
        this.viewSync.changed();
      },
      savedView,
      () => this.link?.lead()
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
      error => this.errors.report(error),
      () => this.controls.changed(false),
      this.link
    );
    this.viewSync = new ChartViewSync(
      model,
      model.spec?.panes.map(pane => pane.id) ?? [],
      () => this.renderer,
      this.controls,
      () => this.interactions,
      this.invalidate,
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
          const wait = cadence.tick - (performance.now() - this.lastTick);
          if (wait <= 0 || this.renderer === undefined) {
            this.lastTick = performance.now();
            this.invalidate();
          } else if (this.tickTimer === undefined) {
            this.tickTimer = setTimeout(() => {
              this.tickTimer = undefined;
              this.lastTick = performance.now();
              this.invalidate();
            }, wait);
          }
        }
      })
    );
    if (model.subscribeLod !== undefined) {
      this.cleanup.push(model.subscribeLod(() => this.invalidate()));
    }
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
      this.restorePending = true;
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
      if (this.dataDirty && (!this.navigation.active || this.restorePending)) {
        this.controls.sync();
        const syncAt = monitor.enabled ? performance.now() : 0;
        this.renderer.sync();
        if (this.restorePending) {
          this.controls.restore();
          this.restorePending = false;
        }
        monitor.record('sync_upload', performance.now() - syncAt);
        this.dataDirty = false;
      }
      this.link?.frame();
      if (!this.restorePending) this.viewSync.frame();
      const ratio = window.devicePixelRatio || 1;
      this.model.updateLod?.(
        lodChoices(this.renderer, this.width, this.height)
      );
      const width = Math.max(1, Math.round(this.width * ratio));
      const height = Math.max(1, Math.round(this.height * ratio));
      if (this.canvas.width !== width) this.canvas.width = width;
      if (this.canvas.height !== height) this.canvas.height = height;
      this.renderer.draw(this.width, this.height, ratio, {
        ...this.theme,
        background: [0, 0, 0, 0],
      });
      assertNotNull(this.tickContext, 'TICK_MEASUREMENT_UNAVAILABLE');
      const { tickContext } = this;
      tickContext.font = this.theme.font;
      const textHeight = tickContext.measureText('Mg');
      const axes = this.renderer
        .chartAxes(this.width, this.height)
        .map(axis => ({
          ...axis,
          sessions:
            axis.options.session_shading === true
              ? axis.scale.calendar?.bands(
                  axis.scale,
                  axis.viewport?.[axis.dimension === 'x' ? 'width' : 'height']
                )
              : undefined,
          ticks: axisTicks(axis, this.format, {
            measure: text => tickContext.measureText(text).width,
            height: Math.max(
              12,
              textHeight.actualBoundingBoxAscent +
                textHeight.actualBoundingBoxDescent
            ),
          }),
        }));
      const viewport = this.renderer.viewport(this.width, this.height);
      const colorbars = colorbarChrome(this.renderer, this.format);
      const streaming = this.controls.streaming(axes);
      this.interactions.frame(this.theme);
      const signature = JSON.stringify({
        detailReady: this.model.lodReady,
        width,
        height,
        viewport,
        theme: this.theme,
        axes: axes.map(axis => [
          axis.id,
          axis.side,
          axis.offset,
          axis.ticks,
          axis.viewport,
          axis.visible,
          axis.backdrop,
          axis.occlusions,
          axis.sessions,
        ]),
        colorbars,
        streaming,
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
          streaming,
        });
      }
      monitor.record('cpu_frame', performance.now() - started);
      const { inputAt } = this;
      const { generation: measurement } = monitor;
      monitor.markStartup('first_frame_submitted');
      if (this.captures.length > 0) {
        const pixels = this.canvas.toDataURL('image/png');
        this.captures.splice(0).forEach(capture => capture.resolve(pixels));
      }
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
      this.captures
        .splice(0)
        .forEach(capture =>
          capture.reject(
            error instanceof Error ? error : new Error(String(error))
          )
        );
      this.errors.report(error);
    }
  };

  /** Capture marks in the rendering task before the browser discards its canvas texture. */
  async png(): Promise<Blob> {
    if (this.closed) throw new Error('RENDERER_CLOSED: cannot export');
    if (this.element.clientWidth <= 0 || this.element.clientHeight <= 0) {
      throw new Error('PNG_EXPORT_FAILED: chart has no visible size');
    }
    const marks = await new Promise<string>((resolve, reject) => {
      this.captures.push({ resolve, reject });
      this.invalidate();
    });
    return exportPng(this.element, marks);
  }

  private benchmark = (event: Event): void => {
    if (!this.model.performance.enabled || !(event instanceof CustomEvent)) {
      return;
    }
    const { reset, read } = event.detail as BenchmarkRequest;
    if (reset === true) this.model.performance.reset();
    const snapshot = this.model.performance.snapshot(this.backend?.bytes);
    if (
      this.model.spec?.layers.some(layer => layer.options.lod !== undefined) ===
      true
    ) {
      snapshot.lod = {
        resident_rows: this.model.arena?.size ?? 0,
        source_rows: this.model.spec.layers.reduce(
          (sum, layer) => sum + (this.model.keys.source(layer.id)?.count ?? 0),
          0
        ),
        levels: [
          ...new Set(
            [...(this.renderer?.groups.values() ?? [])].map(group =>
              Number(group.id.split('/')[1])
            )
          ),
        ].sort((a, b) => a - b),
      };
    }
    read(snapshot);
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
    this.captures
      .splice(0)
      .forEach(capture =>
        capture.reject(new Error('RENDERER_CLOSED: export cancelled'))
      );
    if (this.tickTimer !== undefined) clearTimeout(this.tickTimer);
    this.controls.close();
    this.cleanup.forEach(remove => remove());
    this.releaseDeviceEvents?.();
    this.renderer?.dispose();
    this.navigation.close();
    this.chromeLayout.close();
    this.interactions.close();
    this.link?.close();
    this.viewSync.close();
  }
}
