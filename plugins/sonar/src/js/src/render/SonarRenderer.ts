import { getOrThrow } from '@deephaven/utils';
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
import { rendererViewport, type ChromeMeasurements } from './RendererViewport';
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
}

/** Coordinate model and incremental draw orchestration, usable without DOM or GPU. */
export class SonarRenderer {
  readonly axes: Map<string, AxisState>;

  readonly groups = new Map<string, DrawGroup>();

  readonly layers: Map<number, Layer>;

  readonly hidden = new Set<string>();

  highlighted?: string;

  selected?: ReadonlySet<number>;

  chromeMeasurements?: ChromeMeasurements;

  readonly assignments: GroupStyles;

  onSync?: (changes: ArenaChanges) => void;

  readonly pane: string;

  private initial = true;

  private keyRevision = -1;

  private readonly spacing = new MarkSpacing();

  readonly styles = new Map<number, StyleEncoding>();

  /** Validate only today's render capabilities; preserve the unrestricted wire grammar. */
  constructor(
    private readonly spec: Spec,
    private readonly arena: MarkArena,
    private readonly keys: KeyIndex,
    private readonly backend: Backend
  ) {
    this.assignments = new GroupStyles(keys);
    if (spec.layout.kind !== 'pane' || spec.panes.length !== 1) {
      throw new Error(
        'UNSUPPORTED_LAYOUT: recursive pane rendering arrives in PR 9'
      );
    }
    const pane = spec.panes[0];
    this.pane = pane.id;
    if (pane.coords !== 'cartesian') {
      throw new Error(`UNSUPPORTED_COORDINATES: ${pane.coords}`);
    }
    this.layers = new Map(spec.layers.map(layer => [layer.id, layer]));
    this.axes = rendererAxes(spec, arena);
    for (const layer of spec.layers) {
      if (
        layer.mark === 'heatmap' ||
        layer.options.style_keys === true ||
        layer.options.by_style !== undefined ||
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
    for (const [id, axis] of this.axes) {
      let extent: Extent | undefined;
      if (axisType(axis.definition, axis.channel) === 'category') {
        if (categoriesChanged || this.initial) {
          const entries = new Map<
            bigint,
            { id: bigint; order: bigint; label: string }
          >();
          for (const layer of axis.layers) {
            for (const value of this.keys.categoryEntries(layer.layer, id)) {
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
          const bounds = value.bounds.update(changes);
          if (bounds !== undefined) {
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
      axis.automatic = makeScale(axis.definition, axis.channel, extent);
    }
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
        xCategories: getOrThrow(this.axes, layer.x_axis).positions,
        yCategories: getOrThrow(this.axes, layer.y_axis).positions,
      });
    }
    for (const [id, axis] of this.axes) {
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
          layer.x_axis === id &&
          ['bar', 'heatmap', 'ohlc', 'candlestick'].includes(layer.mark) &&
          coordinate.horizontal !== true
        ) {
          padding = Math.max(padding, (coordinate.cellWidth ?? 1) * 0.5);
        }
        if (
          layer.y_axis === id &&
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
      if (levelText !== '0') continue;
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
          this.arena.groupSlots(layer, group)
        ),
      };
      this.groups.set(id, description);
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
  chartAxes(): readonly ChartAxis[] {
    const offsets = { left: 0, right: 0, top: 0, bottom: 0 };
    const axes: ChartAxis[] = [];
    for (const [id, value] of this.axes) {
      const side =
        value.definition.side ?? (value.dimension === 'x' ? 'bottom' : 'left');
      if ((value.dimension === 'x') !== (side === 'top' || side === 'bottom')) {
        throw new Error(
          `INVALID_AXIS_SIDE: ${id} is not compatible with ${side}`
        );
      }
      axes.push({
        id,
        dimension: value.dimension,
        side,
        offset: offsets[side],
        scale: value.manual ?? value.automatic,
        categories: value.labels,
        options: value.definition.options,
      });
      offsets[side] += side === 'left' || side === 'right' ? 64 : 44;
    }
    return axes;
  }

  /** Leave CSS-pixel margins for DOM labels; GPU viewports use device pixels. */
  viewport(width: number, height: number): Viewport {
    return rendererViewport(
      this.chartAxes(),
      this.colorbars().length,
      this.spec.options.legend,
      width,
      height,
      this.chromeMeasurements
    );
  }

  /** Render with resolved transforms; the backend needs no access to the page. */
  draw(
    width: number,
    height: number,
    pixelRatio: number,
    theme: SonarTheme
  ): void {
    const viewport = this.viewport(width, height);
    this.assignments.update(
      this.groups.values(),
      this.spec.options.style_persistent === true
    );
    for (const style of this.styles.values()) {
      style.groupSlots = this.assignments.slots;
    }
    const dimOpacity = this.spec.options.legend_dim_opacity;
    const physical = {
      x: viewport.x * pixelRatio,
      y: viewport.y * pixelRatio,
      width: viewport.width * pixelRatio,
      height: viewport.height * pixelRatio,
    };
    this.backend.draw(
      Math.round(width * pixelRatio),
      Math.round(height * pixelRatio),
      [...this.layers.values()].map(layer => ({
        layer: layer.id,
        hidden: this.hidden,
        highlighted: this.highlighted,
        dimOpacity: typeof dimOpacity === 'number' ? dimOpacity : 0.3,
        styleSlots: this.assignments.slots,
        selected: this.selected,
        viewport: physical,
        x: this.scale(layer.x_axis),
        y: this.scale(layer.y_axis),
      })),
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
    dimension?: 'x' | 'y'
  ): void {
    for (const axis of this.axes.values()) {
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
  reset(): void {
    for (const axis of this.axes.values()) {
      axis.manual = undefined;
    }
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
