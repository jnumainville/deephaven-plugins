import type { SonarModel } from '../model/SonarModel';
import type { ArenaChanges } from '../model/MarkArena';
import type { SonarRenderer } from '../render/SonarRenderer';
import type { SonarTheme } from '../render/Backend';
import type { WebGpuBackend } from '../render/WebGpuBackend';
import { legendState } from './LegendState';
import type { ChartNavigation } from './ChartNavigation';
import type { TickFormatter } from './ChartController';
import { HoverQueries } from './HoverQueries';
import type { HitResult } from './HitValues';
import type { ChartLink, LinkedCrosshair } from './ChartLink';

export interface LegendItem {
  readonly id: string;
  readonly layer: number;
  readonly group: Readonly<Record<string, string | null>>;
  readonly label: string;
  readonly color: string;
  readonly background?: string;
  readonly swatch?: string;
  readonly symbol?: string;
  readonly hidden: boolean;
  readonly stats: Readonly<Record<string, string>>;
  readonly last?: { y: number; label: string; pane?: string };
}

export interface InteractionChrome {
  readonly items: readonly LegendItem[];
  readonly hits: readonly HitResult[];
  readonly pointer?: { x: number; y: number; pane?: string };
  /** Crosshairs mirrored from a linked figure's pointer; empty while hovering locally. */
  readonly linked: readonly LinkedCrosshair[];
  readonly loading: boolean;
  /** Legend search text, owned here so a Python view controller can set it. */
  readonly search: string;
}

type Model = Pick<SonarModel, 'spec' | 'arena' | 'keys' | 'performance'> &
  Partial<Pick<SonarModel, 'events'>>;

/** Own lazy hover work, stable visibility and widget callbacks without additional tables. */
export class ChartInteractions {
  private readonly queries?: HoverQueries;

  private hits: readonly HitResult[] = [];

  private items: readonly LegendItem[] = [];

  private pointer?: { x: number; y: number; pane?: string };

  private client?: { x: number; y: number };

  private timer?: ReturnType<typeof setTimeout>;

  private generation = 0;

  private pending = false;

  private closed = false;

  private signature = '';

  private pressed?: { x: number; y: number };

  private localHighlight?: string;

  private highlightSignature = 'null';

  private search = '';

  /** Labels a view controller hid; groups that appear later with these labels start hidden. */
  private hiddenLabels = new Set<string>();

  /** Legend ids that existed when `hiddenLabels` was last applied. */
  private labelled = new Set<string>();

  constructor(
    private readonly element: HTMLDivElement,
    private readonly model: Model,
    private readonly renderer: () => SonarRenderer | undefined,
    backend: () => WebGpuBackend | undefined,
    private readonly navigation: ChartNavigation,
    private readonly size: () => readonly [number, number],
    private readonly format: () => TickFormatter,
    private readonly invalidate: () => void,
    private readonly publish: (chrome: InteractionChrome) => void,
    private readonly error: (reason: Error) => void,
    private readonly viewChanged: () => void = () => undefined,
    private readonly link?: ChartLink
  ) {
    if (model.arena === undefined) return;
    const options = model.spec?.options ?? {};
    const full =
      options.interactive === undefined || options.interactive === 'full';
    const hovering =
      options.hover === undefined ? full : options.hover !== false;
    const clicks =
      full &&
      model.spec?.layers.some(
        layer =>
          Array.isArray(layer.options.events) &&
          layer.options.events.some(
            name => name === 'on_click' || name === 'on_annotation_click'
          )
      ) === true;
    if (
      hovering ||
      clicks ||
      options.last_value_labels === true ||
      options.context_menu === true ||
      (full && options.context_menu !== false)
    ) {
      this.queries = new HoverQueries(
        renderer,
        backend,
        model.arena,
        model.keys,
        format,
        error,
        () => this.schedule(),
        model.performance
      );
    }
    if (hovering) {
      element.addEventListener('pointermove', this.move);
      element.addEventListener('pointerleave', this.leave);
    }
    if (clicks) {
      element.addEventListener('pointerdown', this.down);
      element.addEventListener('click', this.click);
    }
  }

  sync(changes: ArenaChanges): void {
    this.queries?.sync(changes);
  }

  /** Resolve the actual context-click position, never a stale last-hover result. */
  async contextHit(x: number, y: number): Promise<HitResult | undefined> {
    if (this.closed || this.navigation.point(x, y) === undefined) {
      return undefined;
    }
    const rect = this.element.getBoundingClientRect();
    const hits = await this.queries?.closest(
      x - rect.left,
      y - rect.top,
      window.devicePixelRatio || 1
    );
    return this.closed ? undefined : hits?.[0];
  }

  /** Publish live dictionary statistics and last labels only after a successful frame. */
  frame(theme: SonarTheme): void {
    if (this.navigation.active) {
      this.clear();
      return;
    }
    const renderer = this.renderer();
    if (renderer === undefined) return;
    if (this.queries !== undefined) this.queries.theme = theme;
    this.items = legendState(
      renderer,
      this.model.keys,
      this.model.spec,
      theme,
      slot => this.queries?.hit(slot),
      this.format()
    );
    if (this.hideNewLabels(renderer)) {
      this.generation += 1;
      this.invalidate();
    }
    this.updateHighlight();
    this.emit();
    this.schedule();
  }

  private emit(): void {
    const [width, height] = this.size();
    const chrome = {
      items: this.items,
      hits: this.hits,
      pointer: this.pointer,
      linked:
        this.pointer === undefined
          ? this.link?.crosshairs(width, height) ?? []
          : [],
      loading: this.queries?.loading ?? false,
      search: this.search,
    };
    const signature = JSON.stringify(chrome);
    if (signature === this.signature) return;
    this.signature = signature;
    this.publish(chrome);
  }

  private event(
    name: string,
    layer: number,
    payload: unknown,
    acknowledge = false
  ): Promise<boolean> {
    const handlers = this.model.spec?.layers.find(l => l.id === layer)?.options
      .events;
    if (!Array.isArray(handlers) || !handlers.includes(name)) {
      return Promise.resolve(true);
    }
    if (this.model.events === undefined) {
      return Promise.reject(new Error('EVENT_TRANSPORT_UNAVAILABLE'));
    }
    return this.model.events.send(name, layer, payload, acknowledge);
  }

  async legend(id: string, isolate = false): Promise<void> {
    const renderer = this.renderer();
    const item = this.items.find(value => value.id === id);
    if (renderer === undefined || item === undefined) return;
    try {
      const accepted = await this.event(
        isolate ? 'on_legend_double_click' : 'on_legend_click',
        item.layer,
        { group: item.group, layer: item.layer },
        true
      );
      if (this.closed || !accepted) return;
      if (isolate) {
        const others = this.items.filter(value => value.id !== id);
        const isolated =
          others.every(value => renderer.hidden.has(value.id)) &&
          !renderer.hidden.has(id);
        renderer.hidden.clear();
        if (!isolated) others.forEach(value => renderer.hidden.add(value.id));
      } else if (renderer.hidden.has(id)) renderer.hidden.delete(id);
      else renderer.hidden.add(id);
      this.generation += 1;
      this.invalidate();
      this.viewChanged();
    } catch (reason) {
      if (!this.closed) {
        this.error(
          reason instanceof Error ? reason : new Error(String(reason))
        );
      }
    }
  }

  /** Legend search text currently applied. */
  get searchText(): string {
    return this.search;
  }

  /** Labels of the legend groups currently hidden. */
  hiddenLabelList(): string[] {
    const renderer = this.renderer();
    if (renderer === undefined) return [];
    return this.items
      .filter(item => renderer.hidden.has(item.id))
      .map(item => item.label);
  }

  /** Set the legend search text, from the search box or a view controller. */
  setSearch(text: string): void {
    if (text === this.search) return;
    this.search = text;
    this.emit();
    this.viewChanged();
  }

  /** Hide exactly the legend groups labelled in `labels`, including ones that appear later. */
  setHiddenLabels(labels: readonly string[]): void {
    const renderer = this.renderer();
    if (renderer === undefined) return;
    this.hiddenLabels = new Set(labels);
    this.labelled = new Set();
    renderer.hidden.clear();
    this.hideNewLabels(renderer);
    this.generation += 1;
    this.invalidate();
    this.viewChanged();
  }

  /** Hide controller-hidden labels on groups not seen since they were set; true if any. */
  private hideNewLabels(renderer: SonarRenderer): boolean {
    if (this.hiddenLabels.size === 0) return false;
    let changed = false;
    for (const item of this.items) {
      if (!this.labelled.has(item.id)) {
        this.labelled.add(item.id);
        if (this.hiddenLabels.has(item.label)) {
          renderer.hidden.add(item.id);
          changed = true;
        }
      }
    }
    return changed;
  }

  highlight(id: string | undefined): void {
    this.localHighlight =
      this.model.spec?.options.legend_highlight === false ? undefined : id;
    this.updateHighlight();
  }

  /** A local legend hover wins; otherwise emphasize the group hovered in a linked figure. */
  private updateHighlight(): void {
    const renderer = this.renderer();
    if (renderer === undefined) return;
    const group = this.link?.hover?.group;
    let ids: string[] | undefined;
    if (this.localHighlight !== undefined) ids = [this.localHighlight];
    else if (group !== undefined) {
      ids = this.items
        .filter(
          item =>
            Object.keys(item.group).length > 0 &&
            Object.entries(item.group).every(
              ([column, value]) => group[column] === value
            )
        )
        .map(item => item.id);
    }
    const signature = JSON.stringify(ids ?? null);
    if (signature === this.highlightSignature) return;
    this.highlightSignature = signature;
    renderer.highlighted = ids === undefined ? undefined : new Set(ids);
    this.invalidate();
  }

  private move = (event: PointerEvent): void => {
    if (
      event.target instanceof Element &&
      event.target.closest('.sonar-tooltip') !== null
    ) {
      this.client = undefined;
      this.generation += 1;
      if (this.timer !== undefined) clearTimeout(this.timer);
      this.timer = undefined;
      return;
    }
    if (
      event.target instanceof Element &&
      event.target.closest('[data-sonar-chrome]') !== null
    ) {
      this.leave();
      return;
    }
    this.client = { x: event.clientX, y: event.clientY };
    this.generation += 1;
    this.schedule();
  };

  private schedule(): void {
    if (
      this.closed ||
      this.client === undefined ||
      this.queries === undefined ||
      this.timer !== undefined
    ) {
      return;
    }
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.hover();
    }, 16);
  }

  private async hover(): Promise<void> {
    if (
      this.pending ||
      this.client === undefined ||
      this.queries === undefined
    ) {
      return;
    }
    const { client } = this;
    const point = this.navigation.point(client.x, client.y);
    if (point === undefined || this.navigation.active) {
      this.clear();
      return;
    }
    const options = this.model.spec?.options ?? {};
    const mode =
      options.hover ??
      (options.interactive === undefined || options.interactive === 'full'
        ? 'closest'
        : false);
    if (mode === false) return;
    const rect = this.element.getBoundingClientRect();
    const pointer = {
      x: client.x - rect.left,
      y: client.y - rect.top,
      pane: point.pane,
    };
    const [width, height] = this.size();
    const { generation } = this;
    this.pending = true;
    try {
      const started = performance.now();
      const hits =
        mode === 'x' || mode === 'x_unified'
          ? this.queries.x(
              point.x,
              point.y,
              mode === 'x_unified',
              width,
              height,
              point.pane
            )
          : await this.queries.closest(
              pointer.x,
              pointer.y,
              window.devicePixelRatio || 1
            );
      this.model.performance.record(
        'hover_lookup',
        performance.now() - started
      );
      if (
        this.closed ||
        this.navigation.active ||
        generation !== this.generation
      ) {
        return;
      }
      const previous = this.hits[0];
      this.hits = hits;
      this.pointer = pointer;
      this.link?.pointer(
        point.pane,
        point.x,
        point.y,
        mode === 'x' || mode === 'x_unified' ? undefined : hits[0]?.group
      );
      const next = hits[0];
      if (previous?.row !== next?.row || previous?.layer !== next?.layer) {
        if (previous !== undefined) {
          await this.event('on_unhover', previous.layer, null);
        }
        if (next !== undefined) await this.event('on_hover', next.layer, next);
      }
      this.emit();
    } catch (reason) {
      if (!this.closed) {
        this.error(
          reason instanceof Error ? reason : new Error(String(reason))
        );
      }
    } finally {
      this.pending = false;
      if (!this.closed && generation !== this.generation) this.schedule();
    }
  }

  private clear(): void {
    const previous = this.hits[0];
    this.hits = [];
    this.pointer = undefined;
    this.link?.clearPointer();
    this.emit();
    if (previous !== undefined) {
      this.event('on_unhover', previous.layer, null).catch(reason =>
        this.error(reason instanceof Error ? reason : new Error(String(reason)))
      );
    }
  }

  private leave = (): void => {
    this.client = undefined;
    this.generation += 1;
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    this.clear();
  };

  private down = (event: PointerEvent): void => {
    this.pressed = { x: event.clientX, y: event.clientY };
  };

  private click = async (event: MouseEvent): Promise<void> => {
    if (
      this.pressed === undefined ||
      event.shiftKey ||
      this.navigation.mode !== 'pan' ||
      Math.hypot(
        event.clientX - this.pressed.x,
        event.clientY - this.pressed.y
      ) > 4 ||
      this.navigation.point(event.clientX, event.clientY) === undefined
    ) {
      return;
    }
    const rect = this.element.getBoundingClientRect();
    const { generation } = this;
    try {
      const hits = await this.queries?.closest(
        event.clientX - rect.left,
        event.clientY - rect.top,
        window.devicePixelRatio || 1
      );
      if (
        this.closed ||
        generation !== this.generation ||
        hits?.[0] === undefined
      ) {
        return;
      }
      await this.event('on_click', hits[0].layer, hits[0]);
      await this.event('on_annotation_click', hits[0].layer, hits[0]);
    } catch (reason) {
      if (!this.closed) {
        this.error(
          reason instanceof Error ? reason : new Error(String(reason))
        );
      }
    }
  };

  close(): void {
    this.closed = true;
    this.generation += 1;
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.queries?.close();
    this.element.removeEventListener('pointermove', this.move);
    this.element.removeEventListener('pointerleave', this.leave);
    this.element.removeEventListener('pointerdown', this.down);
    this.element.removeEventListener('click', this.click);
  }
}
