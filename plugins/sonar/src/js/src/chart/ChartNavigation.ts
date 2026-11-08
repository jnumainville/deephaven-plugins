import type { SonarRenderer } from '../render/SonarRenderer';

/** Canvas navigation ignores DOM chrome and owns pointer capture only during a pan. */
export class ChartNavigation {
  private drag?: { id: number; x: number; y: number };

  constructor(
    private readonly element: HTMLDivElement,
    private readonly renderer: () => SonarRenderer | undefined,
    private readonly size: () => readonly [number, number],
    private readonly invalidate: () => void,
    private readonly input: () => void,
    private readonly enabled: boolean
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

  point(x: number, y: number): { x: number; y: number } | undefined {
    const renderer = this.renderer();
    if (renderer === undefined) return undefined;
    const rect = this.element.getBoundingClientRect();
    const [width, height] = this.size();
    const viewport = renderer.viewport(width, height);
    const px = (x - rect.left - viewport.x) / viewport.width;
    const py = 1 - (y - rect.top - viewport.y) / viewport.height;
    return px < 0 || px > 1 || py < 0 || py > 1 || !Number.isFinite(px + py)
      ? undefined
      : { x: px, y: py };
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
    this.renderer()?.navigate(point.x, point.y, factor, 0, 0, dimension);
    this.invalidate();
  };

  private down = (event: PointerEvent): void => {
    if (
      ChartNavigation.chrome(event) ||
      event.button !== 0 ||
      this.point(event.clientX, event.clientY) === undefined
    ) {
      return;
    }
    this.drag = { id: event.pointerId, x: event.clientX, y: event.clientY };
    this.element.setPointerCapture(event.pointerId);
  };

  private move = (event: PointerEvent): void => {
    const renderer = this.renderer();
    if (this.drag?.id !== event.pointerId || renderer === undefined) return;
    const [width, height] = this.size();
    const viewport = renderer.viewport(width, height);
    if (viewport.width <= 0 || viewport.height <= 0) return;
    renderer.navigate(
      0,
      0,
      1,
      (this.drag.x - event.clientX) / viewport.width,
      (event.clientY - this.drag.y) / viewport.height
    );
    this.drag = { ...this.drag, x: event.clientX, y: event.clientY };
    this.input();
    this.invalidate();
  };

  private up = (event: PointerEvent): void => {
    if (this.drag?.id !== event.pointerId) return;
    this.drag = undefined;
    if (this.element.hasPointerCapture(event.pointerId)) {
      this.element.releasePointerCapture(event.pointerId);
    }
  };

  private reset = (event: MouseEvent): void => {
    if (
      ChartNavigation.chrome(event) ||
      this.point(event.clientX, event.clientY) === undefined
    ) {
      return;
    }
    this.renderer()?.reset();
    this.invalidate();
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
    if (
      this.drag !== undefined &&
      this.element.hasPointerCapture(this.drag.id)
    ) {
      this.element.releasePointerCapture(this.drag.id);
    }
    this.drag = undefined;
  }
}
