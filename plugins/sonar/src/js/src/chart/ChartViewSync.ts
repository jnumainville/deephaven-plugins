import type { SonarModel } from '../model/SonarModel';
import type { RangeBound, ViewAction } from '../model/ViewMessages';
import type { SonarRenderer } from '../render/SonarRenderer';
import type { AxisState } from '../render/RendererAxes';
import {
  pauseAxis,
  resumeAxis,
  streamingEnabled,
} from '../render/StreamingAxis';
import type { Scalar } from '../render/values';
import type { ChartInteractions } from './ChartInteractions';
import { applyRange } from './ChartLink';
import type { ChartViewControls } from './ChartViewControls';
import { axisRanges } from './ViewState';

type Model = Partial<
  Pick<SonarModel, 'onViewAction' | 'sendViewChange' | 'controlled'>
>;

/**
 * Convert a protocol bound to the scalar type of the axis it targets.
 *
 * Integer and time bounds arrive as exact decimal strings. Int64/time axes use
 * bigint scalars, so a fractional number is rounded; double axes use numbers.
 */
function scalar(bound: RangeBound, axis: AxisState): Scalar {
  if (typeof (axis.manual ?? axis.automatic).origin !== 'bigint') {
    return Number(bound);
  }
  return typeof bound === 'string' ? BigInt(bound) : BigInt(Math.round(bound));
}

/**
 * Apply Python view-controller actions and report settled views back to it.
 *
 * Actions reuse the same mechanisms as the toolbar, legend and linked figures,
 * so a controlled chart behaves exactly as if the user had made the change.
 * Reports are debounced and tagged `api` when the latest change came from an
 * action, otherwise `user`.
 */
export class ChartViewSync {
  private readonly queue: ViewAction[] = [];

  private applying = false;

  private origin: 'user' | 'api' = 'user';

  private revision = 0;

  private timer?: ReturnType<typeof setTimeout>;

  private readonly release: () => void;

  constructor(
    private readonly model: Model,
    private readonly panes: readonly string[],
    private readonly renderer: () => SonarRenderer | undefined,
    private readonly controls: ChartViewControls,
    private readonly interactions: () => ChartInteractions,
    private readonly invalidate: () => void,
    private readonly error: (error: Error) => void
  ) {
    this.release =
      model.onViewAction?.(action => {
        this.queue.push(action);
        this.invalidate();
      }) ?? (() => undefined);
  }

  /** Apply queued actions once the renderer has axes; called from each frame. */
  frame(): void {
    const renderer = this.renderer();
    if (renderer === undefined || this.queue.length === 0) return;
    this.queue.splice(0).forEach(action => {
      this.applying = true;
      this.origin = 'api';
      this.revision = action.revision;
      try {
        this.apply(renderer, action);
      } catch (reason) {
        this.error(
          reason instanceof Error ? reason : new Error(String(reason))
        );
      } finally {
        this.applying = false;
      }
    });
  }

  /** Run one action through the matching built-in control. */
  private apply(renderer: SonarRenderer, action: ViewAction): void {
    switch (action.action) {
      case 'range': {
        const { range } = action;
        renderer
          .axesNamed(action.axis)
          .forEach(axis =>
            applyRange(
              axis,
              range === 'auto'
                ? range
                : { min: scalar(range.min, axis), max: scalar(range.max, axis) }
            )
          );
        this.invalidate();
        this.controls.changed();
        break;
      }
      case 'reset':
        this.controls.reset();
        break;
      case 'follow':
        this.follow(renderer, action.axis, action.enabled, action.window);
        break;
      case 'hidden':
        this.interactions().setHiddenLabels(action.labels);
        break;
      case 'search':
        this.interactions().setSearch(action.text);
        break;
      default:
    }
  }

  /** Resume or pause following on one named streaming axis, or all of them. */
  private follow(
    renderer: SonarRenderer,
    name: string | null,
    enabled: boolean,
    window?: string | number
  ): void {
    const targets = new Set<AxisState>(
      name === null ? renderer.axes.values() : renderer.axesNamed(name)
    );
    for (const [id, axis] of renderer.axes) {
      if (targets.has(axis) && streamingEnabled(axis)) {
        targets.delete(axis);
        if (!enabled) pauseAxis(axis);
        else if (window === undefined) resumeAxis(axis);
        else this.controls.follow(id, windowSpanFor(axis, window));
      }
    }
    this.invalidate();
    this.controls.changed();
  }

  /** Note a view change; schedules a report when a view controller is attached. */
  changed(): void {
    if (this.model.controlled !== true) return;
    if (!this.applying) this.origin = 'user';
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.report();
    }, 250);
  }

  /** Send the current ranges, following, hidden labels and search text. */
  private report(): void {
    const renderer = this.renderer();
    if (renderer === undefined) return;
    const ranges: Record<string, (number | string)[]> = {};
    const following: Record<string, boolean> = {};
    for (const pane of this.panes) {
      Object.entries(axisRanges(renderer, pane)).forEach(([key, range]) => {
        ranges[key] ??= range;
      });
      renderer.axesForPane(pane).forEach((axis, key) => {
        if (streamingEnabled(axis)) {
          following[key] ??=
            axis.following === true && axis.manual === undefined;
        }
      });
    }
    const interactions = this.interactions();
    this.model.sendViewChange?.({
      origin: this.origin,
      revision: this.revision,
      state: {
        ranges,
        following,
        hidden: interactions.hiddenLabelList(),
        search: interactions.searchText,
      },
    });
  }

  /** Stop listening for actions and drop any pending report. */
  close(): void {
    this.release();
    clearTimeout(this.timer);
    this.queue.length = 0;
  }
}

/** Map a range-button label to its span; other values are spans already. */
function windowSpanFor(axis: AxisState, window: string | number): string {
  const { options } = axis.definition;
  const buttons = Array.isArray(options.range_buttons)
    ? options.range_buttons
    : [];
  const spans = Array.isArray(options.range_spans) ? options.range_spans : [];
  const index = buttons.findIndex(label => String(label) === String(window));
  return index >= 0 ? String(spans[index]) : String(window);
}
