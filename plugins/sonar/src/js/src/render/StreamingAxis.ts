import type { Axis } from '../spec/sonar-spec';
import type { AxisState } from './RendererAxes';
import {
  makeScale,
  project,
  scaleValue,
  withDomain,
  type AxisScale,
} from './AxisScale';
import { relative, type Scalar } from './values';

export type WindowSpan = Scalar | 'all';

/** A deduplicated named-axis toolbar snapshot, independent of data row counts. */
export interface StreamingControl {
  readonly id: string;
  readonly label: string;
  readonly following: boolean;
  readonly window?: string;
  readonly buttons: readonly { label: string; span: string }[];
}

/** Resolve Python/core-normalized spans; the browser never parses duration syntax. */
export function windowSpan(value: unknown): WindowSpan {
  if (value === 'all') return value;
  if (
    typeof value === 'string' &&
    /^\d+$/.test(value) &&
    BigInt(value) > BigInt(0) &&
    Number.isFinite(Math.fround(Number(value)))
  ) {
    return BigInt(value);
  }
  if (
    typeof value === 'number' &&
    Number.isFinite(Math.fround(value)) &&
    Math.fround(value) > 0
  ) {
    return value;
  }
  throw new Error('INVALID_AXIS: missing or invalid normalized window span');
}

/** Validate the language-neutral viewport contract before allocating subscriptions. */
export function validateStreaming(axis: Axis): void {
  const { options } = axis;
  if (
    options.fit_y_on_window !== undefined &&
    typeof options.fit_y_on_window !== 'boolean'
  ) {
    throw new Error('INVALID_AXIS: fit_y_on_window must be a boolean');
  }
  if (options.follow !== undefined && typeof options.follow !== 'boolean') {
    throw new Error('INVALID_AXIS: follow must be a boolean');
  }
  if (!['fit', 'expand'].includes(String(options.autorange ?? 'fit'))) {
    throw new Error('INVALID_AXIS: autorange must be fit or expand');
  }
  const configured =
    options.follow === true ||
    options.window != null ||
    options.range_buttons != null;
  if (
    configured &&
    (axis.type === 'category' || axis.type === 'log' || options.range != null)
  ) {
    throw new Error(
      'INVALID_AXIS: streaming needs an unfixed linear or time axis'
    );
  }
  /** Resolved scale types must agree with language-neutral span units. */
  const validateSpan = (value: unknown): void => {
    const span = windowSpan(value);
    if (
      span !== 'all' &&
      axis.type !== 'auto' &&
      (axis.type === 'time') !== (typeof span === 'bigint')
    ) {
      throw new Error('INVALID_AXIS: window span units do not match the axis');
    }
  };
  if (options.window != null) validateSpan(options.window_span);
  if (options.range_buttons != null) {
    if (
      !Array.isArray(options.range_buttons) ||
      options.range_buttons.length === 0 ||
      !Array.isArray(options.range_spans) ||
      options.range_buttons.length !== options.range_spans.length ||
      new Set(options.range_buttons).size !== options.range_buttons.length
    ) {
      throw new Error(
        'INVALID_AXIS: range buttons require matching normalized spans'
      );
    }
    options.range_spans.forEach(validateSpan);
  }
}

/** Whether this axis has user-facing streaming controls configured. */
export function streamingEnabled(axis: AxisState): boolean {
  const { options } = axis.definition;
  return (
    options.follow === true ||
    options.window != null ||
    options.range_buttons != null
  );
}

/** Build the current automatic view; annotation extents never move its live edge. */
export function updateStreaming(axis: AxisState, fitted: AxisScale): void {
  let automatic = fitted;
  if (
    axis.definition.options.autorange === 'expand' &&
    axis.expanded !== undefined &&
    axis.expanded.empty !== true
  ) {
    const previous = axis.expanded;
    const low = project(
      relative(scaleValue(previous, previous.min), fitted.origin),
      fitted.origin,
      fitted.type
    );
    const high = project(
      relative(scaleValue(previous, previous.max), fitted.origin),
      fitted.origin,
      fitted.type
    );
    // Data vanishing (e.g. filtered away) keeps the expanded range.
    automatic =
      fitted.empty === true
        ? previous
        : withDomain(
            fitted,
            fitted.origin,
            Math.min(fitted.min, low),
            Math.max(fitted.max, high)
          );
  }
  const expanded = automatic;
  const initialize =
    axis.liveInitialized !== true && axis.liveExtent !== undefined;
  if (
    (axis.following === true || (initialize && axis.window !== undefined)) &&
    axis.liveExtent !== undefined
  ) {
    const end = axis.liveExtent[1];
    if (axis.window !== undefined && axis.window !== 'all') {
      automatic = { ...fitted, origin: end, min: -Number(axis.window), max: 0 };
    } else {
      // Fit the live data, not far-away annotation bounds, when following "all".
      automatic = makeScale(
        axis.definition,
        axis.channel,
        axis.liveExtent,
        fitted.calendar
      );
    }
  }
  Object.assign(axis, {
    automatic,
    fitted,
    expanded,
    liveInitialized: axis.liveInitialized === true || initialize,
    manual:
      initialize &&
      axis.window !== undefined &&
      axis.following !== true &&
      axis.manual === undefined
        ? automatic
        : axis.manual,
  });
}

/** Pause only navigation; transport and data updates continue uninterrupted. */
export function pauseAxis(axis: AxisState): void {
  if (axis.following === true) {
    Object.assign(axis, { manual: axis.manual ?? axis.automatic });
  }
}

/** Resume at the live edge immediately, retaining an optional user-selected window. */
export function resumeAxis(axis: AxisState, span?: WindowSpan): void {
  Object.assign(axis, {
    following: true,
    manual: undefined,
    ...(span === undefined ? {} : { window: span }),
  });
  updateStreaming(axis, axis.fitted ?? axis.automatic);
}
