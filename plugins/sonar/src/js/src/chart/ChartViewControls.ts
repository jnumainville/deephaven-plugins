/* eslint-disable no-continue -- Skip hidden groups and unsupported positional channels in selection loops. */
import type { SonarModel } from '../model/SonarModel';
import type { ChartAxis, SonarRenderer } from '../render/SonarRenderer';
import { Selection } from '../render/Selection';
import { StyleEncoding } from '../render/StyleEncoding';
import { channelReader, NULL_LONG } from '../render/values';
import { makeScale, navigateScale, scaleValue } from '../render/AxisScale';
import { wallValue } from '../render/CalendarScale';
import { positionChannels } from '../render/MarkChannels';
import { normalized } from './HitValues';
import {
  axisRanges,
  restoreView,
  viewState,
  type NavigationMode,
  type ViewState,
} from './ViewState';
import type { ChartNavigation, PlotBox } from './ChartNavigation';
import {
  pauseAxis,
  resumeAxis,
  streamingEnabled,
  windowSpan,
  type StreamingControl,
} from '../render/StreamingAxis';

type Model = Pick<SonarModel, 'spec' | 'arena' | 'keys'> &
  Partial<Pick<SonarModel, 'events'>>;

/** Own view state, selection and settled callbacks without new tables or subscriptions. */
export class ChartViewControls {
  private readonly selection = new Selection();

  private timer?: ReturnType<typeof setTimeout>;

  private readonly outline: HTMLDivElement;

  private closed = false;

  private readonly full: boolean;

  /** Bind optional controls to the same renderer/navigation used for ordinary input. */
  constructor(
    private readonly element: HTMLDivElement,
    private readonly model: Model,
    private readonly renderer: () => SonarRenderer | undefined,
    private readonly navigation: ChartNavigation,
    private readonly invalidate: (data?: boolean) => void,
    private readonly error: (error: Error) => void,
    private readonly save: (state: ViewState) => void,
    private initial?: ViewState,
    private readonly lead: () => void = () => undefined
  ) {
    this.full =
      model.spec?.options.interactive === undefined ||
      model.spec.options.interactive === 'full';
    this.outline = document.createElement('div');
    this.outline.className = 'sonar-selection-box';
    this.outline.hidden = true;
    this.outline.dataset.testid = 'sonar-selection-box';
    element.append(this.outline);
    element.addEventListener('keydown', this.key);
  }

  /** Restore once after the renderer has inferred compatible axis types. */
  restore(): void {
    const renderer = this.renderer();
    if (renderer === undefined || this.initial === undefined) return;
    restoreView(renderer, this.initial);
    this.navigation.mode =
      this.initial.mode === 'select' && !this.full ? 'pan' : this.initial.mode;
  }

  /**
   * Snapshot legend changes immediately and debounce expensive relayout callbacks.
   * Local relayouts make this figure its link group's range source; ranges
   * received from linked figures pass `local = false`.
   */
  changed = (relayout = true, local = true): void => {
    const renderer = this.renderer();
    if (renderer === undefined || this.closed) return;
    this.initial = viewState(renderer, this.navigation.mode);
    this.save(this.initial);
    if (!relayout) return;
    if (local) this.lead();
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = setTimeout(() => {
      this.timer = undefined;
      for (const pane of this.model.spec?.panes ?? []) {
        this.send(
          'on_relayout',
          {
            pane: pane.id,
            axes: axisRanges(renderer, pane.id),
            follow: [...renderer.axesForPane(pane.id).values()].some(
              axis => axis.following === true && axis.manual === undefined
            ),
            following: Object.fromEntries(
              [...renderer.axesForPane(pane.id)].map(([name, axis]) => [
                name,
                axis.following === true && axis.manual === undefined,
              ])
            ),
          },
          pane.id
        );
      }
    }, 250);
  };

  /** Reconcile semantic selections after removals, shifts and recycled slots. */
  sync(): void {
    const renderer = this.renderer();
    if (renderer === undefined || this.model.arena === undefined) return;
    this.selection.refresh(this.model.arena);
    renderer.selected = this.selection.slots;
  }

  /** Switch drag behavior without touching data or geometry. */
  setMode(mode: NavigationMode): void {
    if (
      this.model.spec?.options.interactive === 'static' ||
      (mode === 'select' && !this.full)
    ) {
      return;
    }
    this.navigation.cancel();
    this.navigation.mode = mode;
    this.changed(false);
  }

  /** Return navigation to automatic ranges while retaining legend visibility. */
  reset(): void {
    this.renderer()?.reset();
    this.invalidate();
    this.changed();
  }

  /** Publish one control per shared state, including named-axis range choices. */
  streaming(chartAxes: readonly ChartAxis[]): StreamingControl[] {
    const renderer = this.renderer();
    if (renderer === undefined) return [];
    const seen = new Set();
    const result: StreamingControl[] = [];
    for (const [id, axis] of renderer.axes) {
      if (!streamingEnabled(axis) || seen.has(axis)) continue;
      seen.add(axis);
      const { options } = axis.definition;
      const buttons = Array.isArray(options.range_buttons)
        ? options.range_buttons
        : [];
      const spans = Array.isArray(options.range_spans)
        ? options.range_spans
        : [];
      const choices = buttons.map((label, index) => ({
        label: String(label),
        span: String(spans[index]),
      }));
      if (
        options.window != null &&
        !choices.some(button => button.span === 'all')
      ) {
        choices.push({ label: 'all', span: 'all' });
      }
      const chrome = chartAxes.find(value => value.id === id);
      result.push({
        id,
        label: String(options.title ?? chrome?.name ?? id),
        following: axis.following === true && axis.manual === undefined,
        window: axis.window === undefined ? undefined : String(axis.window),
        buttons: choices,
      });
    }
    return result;
  }

  /** Toggle only viewport following, never source updates or client subscriptions. */
  follow(id: string, span?: string): void {
    const renderer = this.renderer();
    const axis = renderer?.axes.get(id);
    if (axis === undefined || !streamingEnabled(axis)) {
      throw new Error('INVALID_AXIS: unknown streaming axis');
    }
    if (span !== undefined) {
      const value =
        axis.automatic.type === 'time' || span === 'all' ? span : Number(span);
      const parsed = windowSpan(value);
      resumeAxis(axis, parsed);
      if (
        axis.dimension === 'x' &&
        axis.definition.options.fit_y_on_window === true
      ) {
        this.fitDependentY(id);
      }
    } else if (axis.following === true && axis.manual === undefined) {
      pauseAxis(axis);
    } else resumeAxis(axis);
    this.invalidate();
    this.changed();
  }

  /** Fit visible y endpoints after an explicitly opted-in x-window selection. */
  private fitDependentY(id: string): void {
    const renderer = this.renderer();
    const { arena } = this.model;
    if (renderer === undefined || arena === undefined) return;
    const xAxis = renderer.axes.get(id);
    const extents = new Map<
      ReturnType<SonarRenderer['layerAxis']>,
      [number | bigint, number | bigint]
    >();
    for (const group of renderer.groups.values()) {
      if (renderer.hidden.has(group.id)) continue;
      const layer = renderer.layers.get(group.layer);
      if (
        layer === undefined ||
        layer.options.annotation === true ||
        renderer.layerAxis(layer.id, 'x') !== xAxis
      ) {
        continue;
      }
      const { x } = positionChannels(layer);
      const yAxis = renderer.layerAxis(layer.id, 'y');
      if (
        x === undefined ||
        yAxis.definition.options.range !== undefined ||
        yAxis.automatic.type === 'category'
      ) {
        continue;
      }
      const readX = channelReader(arena, x);
      for (const { layer: owner, channel } of yAxis.layers) {
        if (owner !== layer.id) continue;
        const readY = channelReader(arena, channel);
        for (const slot of group.slots) {
          const px = normalized(readX(slot), renderer.layerAxis(layer.id, 'x'));
          const value = readY(slot);
          if (
            px < 0 ||
            px > 1 ||
            !Number.isFinite(px) ||
            !Number.isFinite(Number(value)) ||
            value === NULL_LONG ||
            (yAxis.automatic.type === 'log' && value <= 0)
          ) {
            continue;
          }
          const extent = extents.get(yAxis);
          extents.set(
            yAxis,
            extent === undefined
              ? [value, value]
              : [
                  value < extent[0] ? value : extent[0],
                  value > extent[1] ? value : extent[1],
                ]
          );
        }
      }
    }
    for (const [axis, extent] of extents) {
      axis.manual = makeScale(
        axis.definition,
        axis.channel,
        extent,
        axis.calendar
      );
    }
  }

  /** Emit one plot double-click callback per participating layer. */
  doubleClick = (point: { x: number; y: number; pane?: string }): void => {
    this.send('on_double_click', point, point.pane);
  };

  /** Render a captured box, then select semantic rows or zoom the participating axes. */
  box = (
    box: PlotBox | undefined,
    complete: boolean,
    mode: 'select' | 'zoom'
  ): void => {
    const renderer = this.renderer();
    if (renderer === undefined) return;
    if (box === undefined || complete) this.outline.hidden = true;
    if (box === undefined) return;
    const viewport = renderer.viewport(
      this.element.clientWidth,
      this.element.clientHeight,
      box.pane
    );
    const minX = Math.min(box.x0, box.x1);
    const maxX = Math.max(box.x0, box.x1);
    const minY = Math.min(box.y0, box.y1);
    const maxY = Math.max(box.y0, box.y1);
    if (!complete) {
      Object.assign(this.outline.style, {
        left: `${viewport.x + minX * viewport.width}px`,
        top: `${viewport.y + (1 - maxY) * viewport.height}px`,
        width: `${(maxX - minX) * viewport.width}px`,
        height: `${(maxY - minY) * viewport.height}px`,
      });
      this.outline.hidden = false;
      return;
    }
    if (mode === 'zoom') {
      if (maxX <= minX || maxY <= minY) return;
      for (const axis of new Set(
        renderer.axesForPane(box.pane ?? renderer.pane).values()
      )) {
        const low = axis.dimension === 'x' ? minX : minY;
        const high = axis.dimension === 'x' ? maxX : maxY;
        const scale = axis.manual ?? axis.automatic;
        axis.manual = navigateScale(
          scale,
          0.5,
          high - low,
          (low + high) * 0.5 - 0.5
        );
      }
      this.invalidate();
      this.changed();
      return;
    }
    const { arena } = this.model;
    if (arena === undefined) return;
    const slots: number[] = [];
    const counts = new Map<
      number,
      { layer: number; groups: Record<string, string | null>[]; count: number }
    >();
    for (const group of renderer.groups.values()) {
      if (renderer.hidden.has(group.id)) continue;
      const layer = renderer.layers.get(group.layer);
      if (layer === undefined) continue;
      if (renderer.paneLayers.get(layer.id) !== (box.pane ?? renderer.pane)) {
        continue;
      }
      const channels = positionChannels(layer);
      const xAxis = renderer.layerAxis(layer.id, 'x');
      const yAxis = renderer.layerAxis(layer.id, 'y');
      if (
        channels.x === undefined ||
        channels.y === undefined ||
        xAxis === undefined ||
        yAxis === undefined
      ) {
        continue;
      }
      const x = channelReader(arena, channels.x);
      const y = channelReader(arena, channels.y);
      let count = 0;
      for (const slot of group.slots) {
        const px = normalized(x(slot), xAxis);
        const py = normalized(y(slot), yAxis);
        if (
          arena.active[slot] === 1 &&
          px >= minX &&
          px <= maxX &&
          py >= minY &&
          py <= maxY
        ) {
          slots.push(slot);
          count += 1;
        }
      }
      if (count === 0) continue;
      const entry = counts.get(layer.id) ?? {
        layer: layer.id,
        groups: [],
        count: 0,
      };
      entry.count += count;
      const descriptor = this.model.keys.group(
        layer.id,
        group.group ?? BigInt(0)
      );
      entry.groups.push(
        Object.fromEntries(
          layer.by.map((name, i) => [name, descriptor?.by[i] ?? null])
        )
      );
      counts.set(layer.id, entry);
    }
    this.selection.set(arena, slots);
    renderer.selected = this.selection.slots;
    renderer.selectionPane = box.pane ?? renderer.pane;
    for (const layer of renderer.layers.values()) {
      if (!renderer.styles.has(layer.id)) {
        renderer.styles.set(
          layer.id,
          new StyleEncoding(layer, arena, this.model.keys)
        );
      }
    }
    const ranges = Object.fromEntries(
      [...renderer.axesForPane(box.pane ?? renderer.pane)].map(([id, axis]) => {
        const scale = axis.manual ?? axis.automatic;
        const low = axis.dimension === 'x' ? minX : minY;
        const high = axis.dimension === 'x' ? maxX : maxY;
        return [
          id,
          [low, high].map(t => {
            const value = wallValue(
              scale,
              scaleValue(scale, scale.min + t * (scale.max - scale.min))
            );
            return typeof value === 'bigint' ? String(value) : value;
          }),
        ];
      })
    );
    this.send(
      'on_select',
      {
        pane: box.pane ?? renderer.pane,
        ranges,
        layers: [...counts.values()],
      },
      box.pane ?? renderer.pane
    );
    this.invalidate(true);
  };

  /** Clear selection explicitly; an empty selection remains distinct until cleared. */
  clear(): void {
    if (!this.full) return;
    this.navigation.cancel();
    this.selection.clear();
    const renderer = this.renderer();
    const pane = renderer?.selectionPane ?? renderer?.pane ?? 'p0';
    if (renderer !== undefined) {
      renderer.selected = undefined;
      renderer.selectionPane = undefined;
    }
    this.send('on_deselect', { pane }, pane);
    this.invalidate();
  }

  /** Route callbacks only to layers that actually registered the event. */
  private send(name: string, payload: unknown, pane?: string): void {
    for (const layer of this.model.spec?.layers ?? []) {
      if (
        pane !== undefined &&
        this.renderer()?.paneLayers.get(layer.id) !== pane
      ) {
        continue;
      }
      if (
        !Array.isArray(layer.options.events) ||
        !layer.options.events.includes(name)
      ) {
        continue;
      }
      if (this.model.events === undefined) {
        this.error(new Error('EVENT_TRANSPORT_UNAVAILABLE'));
        return;
      }
      this.model.events.send(name, layer.id, payload).catch(reason => {
        if (!this.closed) {
          this.error(
            reason instanceof Error ? reason : new Error(String(reason))
          );
        }
      });
    }
  }

  /** Escape cancels the current selection without intercepting text entry controls. */
  private key = (event: KeyboardEvent): void => {
    if (
      event.key !== 'Escape' ||
      (event.target instanceof Element &&
        event.target.closest('input, textarea, [contenteditable="true"]'))
    ) {
      return;
    }
    this.navigation.cancel();
    this.clear();
  };

  /** Persist the last view and retire timers/listeners before renderer teardown. */
  close(): void {
    const renderer = this.renderer();
    if (renderer !== undefined) {
      this.save(viewState(renderer, this.navigation.mode));
    }
    this.closed = true;
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.element.removeEventListener('keydown', this.key);
    this.outline.remove();
  }
}
