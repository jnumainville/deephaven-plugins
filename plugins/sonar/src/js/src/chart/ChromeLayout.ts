import type { ChromeMeasurements } from '../render/RendererViewport';

/** Intrinsic widths do not depend on the plot's current reserved margins. */
export function measureChrome(host: HTMLDivElement): ChromeMeasurements {
  const legend = host.querySelector('.sonar-legend')?.getBoundingClientRect();
  const toolbar = host.querySelector('.sonar-toolbar')?.getBoundingClientRect();
  const colorbars = host
    .querySelector('.sonar-colorbars')
    ?.getBoundingClientRect();
  const widths = [...host.querySelectorAll('.sonar-last-values text')].map(
    text => text.getBoundingClientRect().width
  );
  return {
    toolbarHeight: toolbar === undefined ? 0 : Math.ceil(toolbar.height) + 8,
    legendWidth: legend === undefined ? 0 : Math.ceil(legend.width) + 8,
    legendHeight: legend === undefined ? 0 : Math.ceil(legend.height) + 8,
    lastWidth: widths.length === 0 ? 0 : Math.ceil(Math.max(...widths)) + 8,
    colorbarWidth: colorbars === undefined ? 0 : Math.ceil(colorbars.width) + 8,
  };
}

/** Measure actual DOM chrome, including inherited fonts/CSS, without a polling loop. */
export class ChromeLayout {
  measurements?: ChromeMeasurements;

  private readonly resize: ResizeObserver;

  private readonly mutations: MutationObserver;

  private readonly targets = new Set<Element>();

  private frame?: number;

  private signature = '';

  private closed = false;

  constructor(
    private readonly host: HTMLDivElement,
    private readonly publish: (value: ChromeMeasurements) => void
  ) {
    this.resize = new ResizeObserver(this.schedule);
    this.mutations = new MutationObserver(() => {
      this.observe();
      this.schedule();
    });
    this.mutations.observe(host, {
      childList: true,
      characterData: true,
      subtree: true,
    });
    this.observe();
    this.schedule();
  }

  private observe(): void {
    const next = new Set(
      this.host.querySelectorAll(
        '.sonar-toolbar, .sonar-legend, .sonar-last-values text, .sonar-colorbars'
      )
    );
    for (const target of this.targets) {
      if (!next.has(target)) {
        this.resize.unobserve(target);
        this.targets.delete(target);
      }
    }
    for (const target of next) {
      if (!this.targets.has(target)) {
        this.targets.add(target);
        this.resize.observe(target);
      }
    }
  }

  private schedule = (): void => {
    if (this.closed || this.frame !== undefined) return;
    this.frame = requestAnimationFrame(() => {
      this.frame = undefined;
      const measured = measureChrome(this.host);
      const signature = JSON.stringify(measured);
      if (signature === this.signature) return;
      this.signature = signature;
      this.measurements = measured;
      const rightLegend =
        this.host.querySelector('.sonar-legend-right') !== null;
      this.host.style.setProperty(
        '--sn-legend-dock-width',
        `${rightLegend ? measured.legendWidth : 0}px`
      );
      this.host.style.setProperty(
        '--sn-toolbar-height',
        `${measured.toolbarHeight ?? 0}px`
      );
      this.publish(measured);
    });
  };

  close(): void {
    this.closed = true;
    if (this.frame !== undefined) cancelAnimationFrame(this.frame);
    this.resize.disconnect();
    this.mutations.disconnect();
    this.targets.clear();
  }
}
