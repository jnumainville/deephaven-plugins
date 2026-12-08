import { SonarRenderer } from '../render/SonarRenderer';
import type { AxisState } from '../render/RendererAxes';
import {
  project,
  scaleFraction,
  scaleValue,
  withDomain,
  type AxisScale,
} from '../render/AxisScale';
import { businessValue, wallValue } from '../render/CalendarScale';
import { relative, type Scalar } from '../render/values';
import {
  joinLink,
  type LinkedHover,
  type LinkedRange,
  type LinkMessage,
  type LinkOptions,
} from '../link/LinkBus';

/** One synced crosshair line in a peer figure, in CSS pixels within its plot viewport. */
export interface LinkedCrosshair {
  readonly pane: string;
  readonly axis: string;
  readonly dimension: 'x' | 'y';
  readonly position: number;
  readonly viewport: {
    readonly x: number;
    readonly y: number;
    readonly width: number;
    readonly height: number;
  };
}

/** What a range token records: the manual scale, the following window, or autorange. */
type RangeToken = AxisScale | 'auto';

/** Current range identity; following axes expose their moving window so peers track it. */
function rangeToken(axis: AxisState): RangeToken {
  if (axis.manual !== undefined) return axis.manual;
  return axis.following === true ? axis.automatic : 'auto';
}

/** Public wall-clock bounds of a scale; time stays exact bigint nanoseconds. */
function wallRange(scale: AxisScale): LinkedRange {
  return {
    min: wallValue(scale, scaleValue(scale, scale.min)),
    max: wallValue(scale, scaleValue(scale, scale.max)),
  };
}

/** Build a manual scale spanning exact wall-clock bounds, or undefined if incompatible. */
function linkedScale(
  scale: AxisScale,
  min: Scalar,
  max: Scalar
): AxisScale | undefined {
  if (
    scale.type === 'category' ||
    typeof min !== typeof scale.origin ||
    typeof max !== typeof scale.origin
  ) {
    return undefined;
  }
  const low = businessValue(scale, min);
  const high = businessValue(scale, max);
  if (scale.type === 'log' && Number(low) <= 0) return undefined;
  const span = project(relative(high, low), low, scale.type);
  if (!Number.isFinite(span) || Math.fround(0) >= Math.fround(span)) {
    return undefined;
  }
  return withDomain(scale, low, 0, span);
}

/** Mirror one received range onto an axis; incompatible axis types keep their view. */
export function applyRange(axis: AxisState, range: LinkedRange): void {
  if (range === 'auto') {
    SonarRenderer.resetAxis(axis);
    return;
  }
  const scale = linkedScale(
    axis.manual ?? axis.automatic,
    range.min,
    range.max
  );
  if (scale !== undefined) Object.assign(axis, { manual: scale });
}

/**
 * Connect one figure to its page-level link group.
 *
 * Range sync uses a leader model: the figure the user last navigated publishes
 * each changed linked axis once per frame, and every figure that receives a range
 * stops leading. This prevents echoes and lets a following leader drive peers.
 */
export class ChartLink {
  private readonly connection: ReturnType<typeof joinLink>;

  private leader = false;

  private readonly tokens = new Map<string, RangeToken>();

  private incoming = new Map<string, LinkedRange>();

  private remoteHover?: LinkedHover;

  private hoverSignature = '';

  constructor(
    readonly options: LinkOptions,
    private readonly panes: readonly string[],
    private readonly renderer: () => SonarRenderer | undefined,
    private readonly invalidate: () => void,
    private readonly applied: () => void
  ) {
    this.connection = joinLink(options.name, this.receive);
    this.incoming = new Map(this.connection.retained());
  }

  /** The remote pointer to mirror, if hover syncing is enabled and a peer is hovering. */
  get hover(): LinkedHover | undefined {
    return this.options.hover ? this.remoteHover : undefined;
  }

  /** Mark this figure as the range source after a local navigation change. */
  lead(): void {
    this.leader = true;
  }

  /** Apply received ranges, then publish this figure's changes if it is leading. */
  frame(): void {
    const renderer = this.renderer();
    if (renderer === undefined) return;
    if (this.incoming.size > 0) {
      const ranges = this.incoming;
      this.incoming = new Map();
      ranges.forEach((range, name) =>
        renderer.axesNamed(name).forEach(axis => applyRange(axis, range))
      );
      this.record(renderer);
      this.applied();
      return;
    }
    const changed: Record<string, LinkedRange> = {};
    for (const name of this.options.axes) {
      const axis = renderer.axesNamed(name)[0];
      const token = axis === undefined ? undefined : rangeToken(axis);
      if (
        axis !== undefined &&
        token !== undefined &&
        token !== this.tokens.get(name)
      ) {
        this.tokens.set(name, token);
        const scale = axis.manual ?? axis.automatic;
        if (this.leader && scale.type !== 'category') {
          changed[name] = token === 'auto' ? 'auto' : wallRange(scale);
        }
      }
    }
    if (Object.keys(changed).length > 0) {
      this.connection.publish({ kind: 'range', axes: changed });
    }
  }

  /** Share the local pointer as wall-clock coordinates on linked axes in its pane. */
  pointer(
    pane: string,
    x: number,
    y: number,
    group?: Readonly<Record<string, string | null>>
  ): void {
    const renderer = this.renderer();
    if (!this.options.hover || renderer === undefined) return;
    const axes = renderer.axesForPane(pane);
    const coordinates: Record<string, Scalar> = {};
    for (const name of this.options.axes) {
      const axis = axes.get(name);
      const scale =
        axis === undefined ? undefined : axis.manual ?? axis.automatic;
      if (
        axis !== undefined &&
        scale !== undefined &&
        scale.type !== 'category'
      ) {
        const fraction = axis.dimension === 'x' ? x : y;
        coordinates[name] = wallValue(
          scale,
          scaleValue(scale, scale.min + fraction * (scale.max - scale.min))
        );
      }
    }
    this.sendHover({
      coordinates,
      ...(group === undefined || Object.keys(group).length === 0
        ? {}
        : { group }),
    });
  }

  /** Tell peers the pointer left; repeated clears are deduplicated. */
  clearPointer(): void {
    if (this.options.hover) this.sendHover(undefined);
  }

  /** Project the remote pointer onto this figure's linked axes as crosshair lines. */
  crosshairs(width: number, height: number): LinkedCrosshair[] {
    const renderer = this.renderer();
    const { hover } = this;
    if (renderer === undefined || hover === undefined) return [];
    const lines: LinkedCrosshair[] = [];
    for (const pane of this.panes) {
      const axes = renderer.axesForPane(pane);
      const viewport = renderer.viewport(width, height, pane);
      for (const name of this.options.axes) {
        const axis = axes.get(name);
        const value = hover.coordinates[name];
        const scale =
          axis === undefined ? undefined : axis.manual ?? axis.automatic;
        if (
          axis !== undefined &&
          scale !== undefined &&
          value !== undefined &&
          scale.type !== 'category' &&
          typeof value === typeof scale.origin
        ) {
          const fraction = scaleFraction(scale, businessValue(scale, value));
          if (fraction >= 0 && fraction <= 1) {
            lines.push({
              pane,
              axis: name,
              dimension: axis.dimension,
              position:
                axis.dimension === 'x'
                  ? viewport.x + fraction * viewport.width
                  : viewport.y + (1 - fraction) * viewport.height,
              viewport,
            });
          }
        }
      }
    }
    return lines;
  }

  /** Leave the group, clearing any crosshair this figure was showing on peers. */
  close(): void {
    this.clearPointer();
    this.connection.leave();
  }

  private receive = (message: LinkMessage): void => {
    if (message.kind === 'range') {
      this.leader = false;
      for (const [name, range] of Object.entries(message.axes)) {
        if (this.options.axes.includes(name)) this.incoming.set(name, range);
      }
    } else {
      this.remoteHover = message.hover;
    }
    this.invalidate();
  };

  private sendHover(hover: LinkedHover | undefined): void {
    const signature = JSON.stringify(hover ?? null, (_, value) =>
      typeof value === 'bigint' ? value.toString() : value
    );
    if (signature === this.hoverSignature) return;
    this.hoverSignature = signature;
    this.connection.publish({ kind: 'hover', hover });
  }

  /** Remember applied ranges so a later local change is detected against them. */
  private record(renderer: SonarRenderer): void {
    for (const name of this.options.axes) {
      const axis = renderer.axesNamed(name)[0];
      if (axis !== undefined) this.tokens.set(name, rangeToken(axis));
    }
  }
}
