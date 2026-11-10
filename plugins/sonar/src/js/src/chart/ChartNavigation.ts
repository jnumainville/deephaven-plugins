import type { SonarRenderer } from '../render/SonarRenderer';
import { navigateScale } from '../render/AxisScale';
import type { NavigationMode } from './ViewState';

export interface PlotBox {
  pane?: string;
  x0: number;
  y0: number;
  x1: number;
  y1: number;
}

/** Canvas navigation ignores DOM chrome and owns pointer capture only during a pan. */
export class ChartNavigation {
  private drag?: {
    id: number;
    x: number;
    y: number;
    startX: number;
    startY: number;
    axis?: string;
    pane: string;
    box?: 'select' | 'zoom';
  };

  mode: NavigationMode = 'pan';

  active = false;

  private settle?: ReturnType<typeof setTimeout>;

  constructor(
    private readonly element: HTMLDivElement,
    private readonly renderer: () => SonarRenderer | undefined,
    private readonly size: () => readonly [number, number],
    private readonly invalidate: () => void,
    private readonly input: () => void,
    private readonly enabled: boolean,
    private readonly changed: () => void = () => undefined,
    private readonly box: (
      box: PlotBox | undefined,
      complete: boolean,
      mode: 'select' | 'zoom'
    ) => void = () => undefined,
    private readonly doubleClick: (point: {
      x: number;
      y: number;
    }) => void = () => undefined,
    private readonly selectionEnabled = true,
    private readonly activity: (active: boolean) => void = () => undefined
  ) {
    if (!enabled) return;
    element.addEventListener('wheel', this.wheel, { passive: false });
    element.addEventListener('pointerdown', this.down);
    element.addEventListener('pointermove', this.move);
    element.addEventListener('pointerup', this.up);
    element.addEventListener('pointercancel', this.up);
    element.addEventListener('lostpointercapture', this.up);
    element.addEventListener('dblclick', this.reset);
  }

  get dragging(): boolean {
    return this.drag !== undefined;
  }

  /** Keep geometry and remote refinement steady until the entire gesture settles. */
  private touch(): void {
    clearTimeout(this.settle);
    if (!this.active) {
      this.active = true;
      this.activity(true);
    }
    this.settle = setTimeout(() => {
      this.settle = undefined;
      if (this.drag !== undefined) return;
      this.active = false;
      this.activity(false);
    }, 250);
  }

  /** Cancel pointer capture and box chrome, including Escape during a drag. */
  cancel(): void {
    const { drag } = this;
    this.drag = undefined;
    if (drag === undefined) return;
    if (drag.box !== undefined) this.box(undefined, false, drag.box);
    if (this.element.hasPointerCapture(drag.id)) {
      this.element.releasePointerCapture(drag.id);
    }
    this.touch();
  }

  point(
    x: number,
    y: number
  ): { x: number; y: number; pane: string } | undefined {
    const renderer = this.renderer();
    if (renderer === undefined) return undefined;
    const rect = this.element.getBoundingClientRect();
    const [width, height] = this.size();
    const pane = renderer.paneAt(x - rect.left, y - rect.top, width, height);
    if (pane === undefined) return undefined;
    const viewport = renderer.viewport(width, height, pane);
    const px = (x - rect.left - viewport.x) / viewport.width;
    const py = 1 - (y - rect.top - viewport.y) / viewport.height;
    return px < 0 || px > 1 || py < 0 || py > 1 || !Number.isFinite(px + py)
      ? undefined
      : { x: px, y: py, pane };
  }

  private static chrome(event: Event): boolean {
    return (
      event.target instanceof Element &&
      event.target.closest('[data-sonar-chrome]') !== null
    );
  }

  private wheel = (event: WheelEvent): void => {
    if (ChartNavigation.chrome(event)) return;
    const point = this.point(event.clientX, event.clientY);
    if (point === undefined) return;
    this.touch();
    this.input();
    event.preventDefault();
    const [, height] = this.size();
    let unit = 1;
    if (event.deltaMode === 1) unit = 16;
    else if (event.deltaMode === 2) unit = height;
    let dimension: 'x' | 'y' | undefined;
    if (event.shiftKey) dimension = 'x';
    else if (event.altKey) dimension = 'y';
    const factor = Math.exp(
      Math.max(-1, Math.min(1, event.deltaY * unit * 0.001))
    );
    this.renderer()?.navigate(
      point.x,
      point.y,
      factor,
      0,
      0,
      dimension,
      point.pane
    );
    this.invalidate();
    this.changed();
  };

  private down = (event: PointerEvent): void => {
    const axis =
      event.target instanceof Element
        ? event.target
            .closest('[data-sonar-axis]')
            ?.getAttribute('data-sonar-axis') ?? undefined
        : undefined;
    if (
      event.button !== 0 ||
      (axis === undefined &&
        (ChartNavigation.chrome(event) ||
          this.point(event.clientX, event.clientY) === undefined))
    ) {
      return;
    }
    const mode = event.shiftKey && this.selectionEnabled ? 'select' : this.mode;
    let pane = this.point(event.clientX, event.clientY)?.pane;
    if (axis !== undefined && event.target instanceof Element) {
      pane =
        event.target
          .closest('[data-sonar-pane]')
          ?.getAttribute('data-sonar-pane') ?? undefined;
    }
    if (pane == null) return;
    this.drag = {
      id: event.pointerId,
      x: event.clientX,
      y: event.clientY,
      startX: event.clientX,
      startY: event.clientY,
      axis,
      pane,
      box: axis === undefined && mode !== 'pan' ? mode : undefined,
    };
    this.element.focus({ preventScroll: true });
    this.element.setPointerCapture(event.pointerId);
    this.touch();
  };

  private move = (event: PointerEvent): void => {
    const renderer = this.renderer();
    if (this.drag?.id !== event.pointerId || renderer === undefined) return;
    const [width, height] = this.size();
    const viewport = renderer.viewport(width, height, this.drag.pane);
    if (viewport.width <= 0 || viewport.height <= 0) return;
    if (this.drag.box !== undefined) {
      const box = this.dragBox(event.clientX, event.clientY);
      this.box(box, false, this.drag.box);
      return;
    }
    if (this.drag.axis !== undefined) {
      const axis = renderer.axes.get(this.drag.axis);
      if (axis === undefined) return;
      const horizontal = axis.dimension === 'x';
      const delta = horizontal
        ? event.clientX - this.drag.x
        : this.drag.y - event.clientY;
      const rect = this.element.getBoundingClientRect();
      const position = horizontal
        ? (this.drag.startX - rect.left - viewport.x) / viewport.width
        : 1 - (this.drag.startY - rect.top - viewport.y) / viewport.height;
      let anchor = 0.5;
      if (position < 0.2) anchor = 1;
      else if (position > 0.8) anchor = 0;
      axis.manual = navigateScale(
        axis.manual ?? axis.automatic,
        anchor,
        Math.exp(delta * 0.01)
      );
    } else {
      renderer.navigate(
        0,
        0,
        1,
        (this.drag.x - event.clientX) / viewport.width,
        (event.clientY - this.drag.y) / viewport.height,
        undefined,
        this.drag.pane
      );
    }
    this.drag = { ...this.drag, x: event.clientX, y: event.clientY };
    this.touch();
    this.input();
    this.invalidate();
    this.changed();
  };

  /** Clamp captured drags to the plot without losing the original anchor. */
  private dragBox(x: number, y: number): PlotBox | undefined {
    if (this.drag === undefined) return undefined;
    const rect = this.element.getBoundingClientRect();
    const [width, height] = this.size();
    const viewport = this.renderer()?.viewport(width, height, this.drag.pane);
    if (viewport === undefined) return undefined;
    const clamp = (value: number): number => Math.max(0, Math.min(1, value));
    return {
      pane: this.drag.pane,
      x0: clamp((this.drag.startX - rect.left - viewport.x) / viewport.width),
      y0: clamp(
        1 - (this.drag.startY - rect.top - viewport.y) / viewport.height
      ),
      x1: clamp((x - rect.left - viewport.x) / viewport.width),
      y1: clamp(1 - (y - rect.top - viewport.y) / viewport.height),
    };
  }

  private up = (event: PointerEvent): void => {
    if (this.drag?.id !== event.pointerId) return;
    const { box } = this.drag;
    if (box !== undefined) {
      const complete =
        event.type === 'pointerup' &&
        Math.hypot(
          event.clientX - this.drag.startX,
          event.clientY - this.drag.startY
        ) >= 4;
      this.box(
        complete ? this.dragBox(event.clientX, event.clientY) : undefined,
        complete,
        box
      );
    }
    this.drag = undefined;
    if (this.element.hasPointerCapture(event.pointerId)) {
      this.element.releasePointerCapture(event.pointerId);
    }
    if (box === 'select') {
      clearTimeout(this.settle);
      this.settle = undefined;
      this.active = false;
      this.activity(false);
    } else this.touch();
  };

  private reset = (event: MouseEvent): void => {
    if (
      ChartNavigation.chrome(event) ||
      this.point(event.clientX, event.clientY) === undefined
    ) {
      return;
    }
    const point = this.point(event.clientX, event.clientY);
    if (point !== undefined) this.doubleClick(point);
    this.renderer()?.reset(point?.pane);
    this.invalidate();
    this.changed();
  };

  close(): void {
    if (!this.enabled) return;
    this.element.removeEventListener('wheel', this.wheel);
    this.element.removeEventListener('pointerdown', this.down);
    this.element.removeEventListener('pointermove', this.move);
    this.element.removeEventListener('pointerup', this.up);
    this.element.removeEventListener('pointercancel', this.up);
    this.element.removeEventListener('lostpointercapture', this.up);
    this.element.removeEventListener('dblclick', this.reset);
    this.cancel();
    clearTimeout(this.settle);
    const wasActive = this.active;
    this.active = false;
    if (wasActive) this.activity(false);
  }
}
