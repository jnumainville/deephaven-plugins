import { getOrThrow } from '@deephaven/utils';
import { CalendarScale } from './CalendarScale';
import { sourceExtent } from '../model/LodMetadata';
import { updateStreaming, streamingEnabled, windowSpan } from './StreamingAxis';
import type { KeyIndex } from '../model/KeyIndex';
import type { ArenaChanges, MarkArena } from '../model/MarkArena';
import type { Axis, Layer, Spec } from '../spec/sonar-spec';
import type { Extent } from './BoundsIndex';
import {
  axisType,
  makeScale,
  navigateScale,
  type AxisScale,
} from './AxisScale';
import { MarkSpacing, connectedSlots, positionChannels } from './MarkChannels';
import { rendererAxes, type AxisState } from './RendererAxes';
import {
  alignSharedViewports,
  rendererViewport,
  type ChromeMeasurements,
} from './RendererViewport';
import {
  paneAxisKey,
  paneLayout,
  paneOcclusions,
  uncovered,
} from './PaneLayout';
import { GroupStyles } from './GroupStyles';
import { StyleEncoding, STYLE_NAMES } from './StyleEncoding';
import type {
  Backend,
  Coordinates,
  DrawGroup,
  SonarTheme,
  Viewport,
} from './Backend';

/** Axis geometry and labels passed to DOM chrome without exposing GPU resources. */
export interface ChartAxis {
  readonly id: string;
  readonly dimension: 'x' | 'y';
  readonly side: 'left' | 'right' | 'top' | 'bottom';
  readonly offset: number;
  readonly scale: AxisScale;
  readonly categories: readonly string[];
  readonly options: Axis['options'];
  readonly pane?: string;
  readonly name?: string;
  readonly viewport?: Viewport;
  readonly visible?: boolean;
  readonly backdrop?: Viewport;
  readonly occlusions?: readonly Viewport[];
  readonly sessions?: readonly {
    start: number;
    end: number;
    alternate: boolean;
  }[];
}

/** Coordinate model and incremental draw orchestration, usable without DOM or GPU. */
export class SonarRenderer {
  private calendarRevision = -1;

  readonly axes: Map<string, AxisState>;

  readonly groups = new Map<string, DrawGroup>();

  readonly layers: Map<number, Layer>;

  readonly hidden = new Set<string>();

  /** Legend item ids drawn at full opacity; others dim. Undefined means no highlight. */
  highlighted?: ReadonlySet<string>;

  selected?: ReadonlySet<number>;

  selectionPane?: string;

  chromeMeasurements?: ChromeMeasurements;

  readonly assignments: GroupStyles;

  onSync?: (changes: ArenaChanges) => void;

  readonly pane: string;

  readonly paneLayers = new Map<number, string>();

  private readonly axisNames = new Map<
    string,
    { pane: string; name: string; definition: Axis }
  >();

  private initial = true;

  private keyRevision = -1;

  private readonly spacing = new MarkSpacing();

  readonly styles = new Map<number, StyleEncoding>();

  /** Validate only today's render capabilities; preserve the unrestricted wire grammar. */
  constructor(
    private readonly spec: Spec,
    private readonly arena: MarkArena,
    readonly keys: KeyIndex,
    private readonly backend: Backend
  ) {
    this.assignments = new GroupStyles(keys);
    paneLayout(spec, { x: 0, y: 0, width: 1, height: 1 });
    const pane = spec.panes[0];
    this.pane = pane.id;
    for (const value of spec.panes) {
      if (value.coords !== 'cartesian') {
        throw new Error(`UNSUPPORTED_COORDINATES: ${value.coords}`);
      }
      value.layers.forEach(id => this.paneLayers.set(id, value.id));
      Object.entries(value.axes).forEach(([name, definition]) =>
        this.axisNames.set(paneAxisKey(spec, value.id, name), {
          pane: value.id,
          name,
          definition,
        })
      );
    }
    this.layers = new Map(spec.layers.map(layer => [layer.id, layer]));
    this.axes = rendererAxes(spec, arena);
    for (const layer of spec.layers) {
      if (
        layer.mark === 'heatmap' ||
        layer.mark === 'text' ||
        layer.options.style_keys === true ||
        layer.options.by_style !== undefined ||
        layer.options.fill_gradient !== undefined ||
        STYLE_NAMES.some(
          name =>
            layer.channels[name] !== undefined ||
            Object.keys(layer.options).some(
              option => option === name || option.startsWith(`${name}_`)
            )
        )
      ) {
        this.styles.set(layer.id, new StyleEncoding(layer, arena, keys));
      }
    }
  }

  /** Consume coalesced model changes once, preserving untouched GPU payloads and indices. */
  sync(): void {
    let changes = this.arena.takeChanges();
    if (this.initial) {
      changes = {
        ...changes,
        resized: true,
        groups: new Set(this.arena.groupIds()),
      };
    }
    const categoriesChanged = this.keyRevision !== this.keys.categoryRevision;
    for (const axis of new Set(this.axes.values())) {
      if (
        axis.definition.options.calendar != null &&
        (this.calendarRevision !== this.keys.calendarRevision || this.initial)
      ) {
        const owner = axis.layers[0];
        if (owner === undefined) {
          throw new Error('INVALID_CALENDAR: missing coordinate source');
        }
        const layer = getOrThrow(this.layers, owner.layer);
        const name = axis.dimension === 'x' ? layer.x_axis : layer.y_axis;
        axis.calendar = new CalendarScale(
          this.keys.calendarEntries(owner.layer, name)
        );
      }
      let extent: Extent | undefined;
      let liveExtent: Extent | undefined;
      if (axisType(axis.definition, axis.channel) === 'category') {
        if (categoriesChanged || this.initial) {
          const entries = new Map<
            bigint,
            { id: bigint; order: bigint; label: string }
          >();
          for (const layer of axis.layers) {
            const definition = getOrThrow(this.layers, layer.layer);
            const name =
              axis.dimension === 'x' ? definition.x_axis : definition.y_axis;
            for (const value of this.keys.categoryEntries(layer.layer, name)) {
              entries.set(value.id, value);
            }
          }
          const ordered = [...entries.values()].sort((a, b) => {
            if (a.order !== b.order) return a.order < b.order ? -1 : 1;
            return a.id < b.id ? -1 : Number(a.id !== b.id);
          });
          axis.positions = new Map(ordered.map((value, i) => [value.id, i]));
          axis.labels = ordered.map(value => value.label);
        }
        extent = [-0.5, Math.max(0.5, axis.labels.length - 0.5)];
      } else {
        for (const value of axis.layers) {
          const definition = getOrThrow(this.layers, value.layer);
          const channelName = Object.entries(definition.channels).find(
            ([, channel]) => channel === value.channel
          )?.[0];
          const delivered = value.bounds.update(changes);
          const bounds =
            (axis.dimension === 'x' || definition.mark !== 'bar'
              ? sourceExtent(
                  this.keys.source(value.layer),
                  axisType(axis.definition, value.channel) === 'log'
                    ? `positive_${channelName ?? axis.dimension}`
                    : channelName ?? axis.dimension,
                  value.channel
                )
              : undefined) ?? delivered;
          if (bounds !== undefined) {
            if (this.layers.get(value.layer)?.options.annotation !== true) {
              const live =
                axis.dimension === 'x' && delivered !== undefined
                  ? ([
                      bounds[0],
                      delivered[1] < bounds[1] ? delivered[1] : bounds[1],
                    ] as const)
                  : bounds;
              liveExtent =
                liveExtent === undefined
                  ? live
                  : [
                      live[0] < liveExtent[0] ? live[0] : liveExtent[0],
                      live[1] > liveExtent[1] ? live[1] : liveExtent[1],
                    ];
            }
            extent =
              extent === undefined
                ? bounds
                : [
                    bounds[0] < extent[0] ? bounds[0] : extent[0],
                    bounds[1] > extent[1] ? bounds[1] : extent[1],
                  ];
          }
        }
      }
      axis.liveExtent = liveExtent;
      axis.automatic = makeScale(
        axis.definition,
        axis.channel,
        extent,
        axis.calendar
      );
    }
    this.calendarRevision = this.keys.calendarRevision;
    const coordinates = new Map<number, Coordinates>();
    for (const layer of this.layers.values()) {
      const positional = positionChannels(layer);
      const x = positional.x ?? positional.y;
      const y = positional.y ?? positional.x;
      if (x === undefined || y === undefined) {
        throw new Error('MISSING_CHANNEL: rule');
      }
      const horizontal =
        (layer.mark === 'bar' && y.type === 'cat') ||
        (layer.mark === 'rule' && positional.x === undefined);
      const spacing = this.spacing.forLayer(this.arena, layer, changes);
      const style = this.styles.get(layer.id);
      style?.update(changes);
      coordinates.set(layer.id, {
        x,
        y,
        extra: layer.channels,
        horizontal,
        style,
        cellWidth: spacing[0],
        cellHeight: spacing[1],
        xCategories: this.layerAxis(layer.id, 'x').positions,
        yCategories: this.layerAxis(layer.id, 'y').positions,
      });
    }
    for (const axis of new Set(this.axes.values())) {
      if (
        axis.automatic.type === 'category' ||
        axis.automatic.type === 'log' ||
        axis.definition.options.range !== undefined
      ) {
        continue;
      }
      let padding = 0;
      for (const layer of this.layers.values()) {
        const coordinate = getOrThrow(coordinates, layer.id);
        if (
          this.layerAxis(layer.id, 'x') === axis &&
          ['bar', 'heatmap', 'ohlc', 'candlestick'].includes(layer.mark) &&
          coordinate.horizontal !== true
        ) {
          padding = Math.max(padding, (coordinate.cellWidth ?? 1) * 0.5);
        }
        if (
          this.layerAxis(layer.id, 'y') === axis &&
          (layer.mark === 'heatmap' ||
            (layer.mark === 'bar' && coordinate.horizontal === true))
        ) {
          padding = Math.max(padding, (coordinate.cellHeight ?? 1) * 0.5);
        }
      }
      axis.automatic = {
        ...axis.automatic,
        min: axis.automatic.min - padding,
        max: axis.automatic.max + padding,
      };
    }
    for (const axis of new Set(this.axes.values())) {
      updateStreaming(axis, axis.automatic);
    }
    const changed: DrawGroup[] = [];
    const groupChanges = new Set(changes.groups);
    if (changes.columns.size > 0) {
      for (const id of this.arena.groupIds()) {
        const layer = this.layers.get(Number(id.split('/')[0]));
        if (layer?.options.connect_gaps === true) groupChanges.add(id);
      }
    }
    for (const id of groupChanges) {
      const [layerText, levelText, groupText] = id.split('/');
      const layer = Number(layerText);
      const group = BigInt(groupText);
      const value = getOrThrow(this.layers, layer);
      const description: DrawGroup = {
        id,
        layer,
        point: !['line', 'area'].includes(value.mark),
        mark: value.mark,
        shape:
          typeof value.options.line_shape === 'string'
            ? value.options.line_shape
            : 'linear',
        mode:
          typeof value.options.barmode === 'string'
            ? value.options.barmode
            : 'group',
        palette: this.keys.paletteSlot(group) ?? 0,
        group,
        grouped: value.by.length > 0,
        slots: connectedSlots(
          this.arena,
          value,
          this.arena.groupSlots(layer, group, Number(levelText))
        ),
      };
      if (description.slots.length === 0) this.groups.delete(id);
      else this.groups.set(id, description);
      changed.push(description);
    }

    this.backend.sync(
      this.arena,
      changes,
      coordinates,
      changed,
      categoriesChanged
    );
    this.keyRevision = this.keys.categoryRevision;
    this.initial = false;
    this.onSync?.(changes);
  }

  /** Expose only active continuous color scales; no colorbar resources for plain charts. */
  colorbars(): readonly {
    layer: number;
    label: string;
    domain: readonly number[];
    stops: readonly string[];
  }[] {
    return [...this.styles.values()].flatMap(style => {
      const channel = style.layer.channels.color;
      if (channel === undefined || channel.type === 'cat') return [];
      return [
        {
          layer: style.layer.id,
          label:
            typeof style.layer.options.color_label === 'string'
              ? style.layer.options.color_label
              : channel.column,
          domain: style.domains.get('color') ?? [0, 1],
          stops: style.stops(),
        },
      ];
    });
  }

  /** Resolve named axes and outward offsets without imposing an axis count limit. */
  chartAxes(width?: number, height?: number): readonly ChartAxis[] {
    const offsets = new Map<
      string,
      { left: number; right: number; top: number; bottom: number }
    >();
    const areas = paneLayout(this.spec, { x: 0, y: 0, width: 1, height: 1 });
    const axes: ChartAxis[] = [];
    for (const [id, value] of this.axes) {
      const owner = getOrThrow(this.axisNames, id);
      const lanes = offsets.get(owner.pane) ?? {
        left: 0,
        right: 0,
        top: 0,
        bottom: 0,
      };
      offsets.set(owner.pane, lanes);
      const side =
        owner.definition.side ?? (value.dimension === 'x' ? 'bottom' : 'left');
      if ((value.dimension === 'x') !== (side === 'top' || side === 'bottom')) {
        throw new Error(
          `INVALID_AXIS_SIDE: ${id} is not compatible with ${side}`
        );
      }
      const area = getOrThrow(areas, owner.pane);
      const option = value.dimension === 'x' ? 'show_x' : 'show_y';
      const pane = this.spec.panes.find(
        candidate => candidate.id === owner.pane
      );
      const all =
        (pane?.options[option] ?? this.spec.options[option]) === 'all';
      const hidden =
        !all &&
        [...this.axes].some(([otherId, other]) => {
          if (other !== value || otherId === id) return false;
          const peer = getOrThrow(
            areas,
            getOrThrow(this.axisNames, otherId).pane
          );
          if (value.dimension === 'x') {
            const overlaps =
              peer.x < area.x + area.width && peer.x + peer.width > area.x;
            return (
              overlaps &&
              (side === 'top'
                ? peer.y < area.y
                : peer.y + peer.height > area.y + area.height)
            );
          }
          const overlaps =
            peer.y < area.y + area.height && peer.y + peer.height > area.y;
          return (
            overlaps &&
            (side === 'left'
              ? peer.x < area.x
              : peer.x + peer.width > area.x + area.width)
          );
        });
      axes.push({
        id,
        pane: owner.pane,
        name: owner.name,
        visible: !hidden,
        dimension: value.dimension,
        side,
        offset: lanes[side],
        scale: value.manual ?? value.automatic,
        categories: value.labels,
        options: owner.definition.options,
      });
      if (!hidden) lanes[side] += side === 'left' || side === 'right' ? 64 : 44;
    }
    if (width === undefined || height === undefined) return axes;
    const viewports = this.viewports(width, height, axes);
    const tiles = this.paneAreas(width, height);
    const covers = paneOcclusions(this.spec, tiles);
    return axes.map(axis => ({
      ...axis,
      viewport: getOrThrow(viewports, axis.pane ?? this.pane),
      backdrop:
        this.spec.panes.find(pane => pane.id === axis.pane)?.options.rect ===
        undefined
          ? undefined
          : getOrThrow(tiles, axis.pane ?? this.pane),
      occlusions: covers.get(axis.pane ?? this.pane),
    }));
  }

  /** Resolve one layer's named axes without leaking pane-scoped wire keys to callers. */
  layerAxis(layer: number, dimension: 'x' | 'y'): AxisState {
    return getOrThrow(this.axes, this.axisKey(layer, dimension));
  }

  /** Return stable saved-view and DOM identities for a layer's axis. */
  axisKey(layer: number, dimension: 'x' | 'y'): string {
    const value = getOrThrow(this.layers, layer);
    return paneAxisKey(
      this.spec,
      getOrThrow(this.paneLayers, layer),
      dimension === 'x' ? value.x_axis : value.y_axis
    );
  }

  /** Share transforms but keep viewport ownership local to each pane. */
  axesForPane(pane: string): Map<string, AxisState> {
    return new Map(
      [...this.axes]
        .filter(([id]) => this.axisNames.get(id)?.pane === pane)
        .map(([id, state]) => [getOrThrow(this.axisNames, id).name, state])
    );
  }

  /** Tile all pane rectangles once in figure space, reserving global chrome separately. */
  viewports(
    width: number,
    height: number,
    axes = this.chartAxes()
  ): Map<string, Viewport> {
    if (
      this.spec.panes.length === 1 &&
      this.spec.panes[0].options.rect === undefined &&
      this.spec.options.rect === undefined
    ) {
      return new Map([
        [
          this.pane,
          rendererViewport(
            axes.filter(axis => axis.visible !== false),
            this.colorbars().length,
            this.spec.options.legend,
            width,
            height,
            this.chromeMeasurements
          ),
        ],
      ]);
    }
    const areas = this.paneAreas(width, height);
    const plots = new Map(
      [...areas].map(([pane, area]) => {
        const local = rendererViewport(
          axes.filter(axis => axis.pane === pane && axis.visible !== false),
          0,
          false,
          area.width,
          area.height
        );
        return [pane, { ...local, x: local.x + area.x, y: local.y + area.y }];
      })
    );
    alignSharedViewports(areas, plots, axes);
    return plots;
  }

  /** Full pane tiles include axis labels so inset backgrounds cover underlying chrome too. */
  private paneAreas(width: number, height: number): Map<string, Viewport> {
    const outer = rendererViewport(
      [],
      this.colorbars().length,
      this.spec.options.legend,
      width,
      height,
      this.chromeMeasurements
    );
    return paneLayout(this.spec, outer);
  }

  /** Find the topmost pane at a CSS-pixel point; overlay hit routing follows draw order. */
  paneAt(
    x: number,
    y: number,
    width: number,
    height: number
  ): string | undefined {
    const plots = this.viewports(width, height);
    for (const [pane, area] of [...this.paneAreas(width, height)].reverse()) {
      const v = getOrThrow(plots, pane);
      if (x >= v.x && x <= v.x + v.width && y >= v.y && y <= v.y + v.height) {
        return pane;
      }
      if (
        this.spec.panes.find(value => value.id === pane)?.options.rect !==
          undefined &&
        x >= area.x &&
        x <= area.x + area.width &&
        y >= area.y &&
        y <= area.y + area.height
      ) {
        return undefined;
      }
    }
    return undefined;
  }

  /** Leave CSS-pixel margins for DOM labels; GPU viewports use device pixels. */
  viewport(width: number, height: number, pane = this.pane): Viewport {
    return getOrThrow(this.viewports(width, height), pane);
  }

  /** Render with resolved transforms; the backend needs no access to the page. */
  draw(
    width: number,
    height: number,
    pixelRatio: number,
    theme: SonarTheme
  ): void {
    const viewports = this.viewports(width, height);
    const covers = paneOcclusions(this.spec, this.paneAreas(width, height));
    /** Convert layout pixels only at the backend boundary. */
    const physical = (v: Viewport): Viewport => ({
      x: v.x * pixelRatio,
      y: v.y * pixelRatio,
      width: v.width * pixelRatio,
      height: v.height * pixelRatio,
    });
    this.assignments.update(
      this.groups.values(),
      this.spec.options.style_persistent === true,
      [...this.layers.values()]
        .filter(layer => layer.options.lod !== undefined)
        .map(layer => layer.id)
    );
    for (const style of this.styles.values()) {
      style.groupSlots = this.assignments.slots;
    }
    const dimOpacity = this.spec.options.legend_dim_opacity;
    this.backend.draw(
      Math.round(width * pixelRatio),
      Math.round(height * pixelRatio),
      [...this.layers.values()].map(layer => {
        const pane = getOrThrow(this.paneLayers, layer.id);
        const viewport = getOrThrow(viewports, pane);
        const occlusions = getOrThrow(covers, pane);
        return {
          layer: layer.id,
          hidden: this.hidden,
          highlighted: this.highlighted,
          dimOpacity: typeof dimOpacity === 'number' ? dimOpacity : 0.3,
          styleSlots: this.assignments.slots,
          clips:
            occlusions.length === 0
              ? undefined
              : uncovered(viewport, occlusions).map(physical),
          selected:
            this.selectionPane === undefined || this.selectionPane === pane
              ? this.selected
              : undefined,
          viewport: physical(viewport),
          x: this.scale(this.axisKey(layer.id, 'x')),
          y: this.scale(this.axisKey(layer.id, 'y')),
        };
      }),
      theme,
      pixelRatio
    );
  }

  /** Zoom/pan selected dimensions around normalized plot coordinates, retaining source data. */
  navigate(
    x: number,
    y: number,
    factor: number,
    dx = 0,
    dy = 0,
    dimension?: 'x' | 'y',
    pane?: string
  ): void {
    for (const axis of new Set(
      pane === undefined ? this.axes.values() : this.axesForPane(pane).values()
    )) {
      if (dimension !== undefined && axis.dimension !== dimension) continue;
      axis.manual = navigateScale(
        axis.manual ?? axis.automatic,
        axis.dimension === 'x' ? x : y,
        factor,
        axis.dimension === 'x' ? dx : dy
      );
    }
  }

  /** Resume autorange after a double-click; subsequent ticks update the domain again. */
  reset(pane?: string): void {
    for (const axis of new Set(
      pane === undefined ? this.axes.values() : this.axesForPane(pane).values()
    )) {
      SonarRenderer.resetAxis(axis);
    }
  }

  /** Return one shared axis to its configured autorange or follow behavior. */
  static resetAxis(axis: AxisState): void {
    Object.assign(axis, {
      manual: undefined,
      expanded: undefined,
      liveInitialized: false,
    });
    if (streamingEnabled(axis)) {
      Object.assign(axis, {
        following: axis.definition.options.follow === true,
        window:
          axis.definition.options.window_span === undefined
            ? undefined
            : windowSpan(axis.definition.options.window_span),
      });
    }
    updateStreaming(axis, axis.fitted ?? axis.automatic);
  }

  /** Every distinct axis state with this name in any pane; shared axes appear once. */
  axesNamed(name: string): AxisState[] {
    return [
      ...new Set(
        [...this.axes]
          .filter(([id]) => this.axisNames.get(id)?.name === name)
          .map(([, state]) => state)
      ),
    ];
  }

  /** Release figure resources, never the page's shared device. */
  dispose(): void {
    this.backend.dispose();
    this.groups.clear();
  }

  /** Return one axis's active range by its wire identity. */
  private scale(id: string): AxisScale {
    const value = getOrThrow(this.axes, id);
    return value.manual ?? value.automatic;
  }
}
