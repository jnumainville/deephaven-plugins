import type { dh } from '@deephaven/jsapi-types';
import type { ChartAxis, SonarRenderer } from '../render/SonarRenderer';
import { makeScale, scaleValue } from '../render/AxisScale';
import { wallValue } from '../render/CalendarScale';
import type { Scalar } from '../render/values';
import type { Colorbar } from './Colorbars';

/** Format colorbar endpoints through the same Deephaven user settings as plot axes. */
export function colorbarChrome(
  renderer: SonarRenderer,
  format: (axis: ChartAxis, value: Scalar) => string
): readonly Colorbar[] {
  return renderer.colorbars().map(bar => {
    const axis: ChartAxis = {
      id: `color-${bar.layer}`,
      dimension: 'y',
      side: 'right',
      offset: 0,
      categories: [],
      options: {},
      scale: makeScale(
        { type: 'linear', side: null, options: {} },
        { column: bar.label, slot: '', type: 'f64', dtype: 'double' }
      ),
    };
    return { ...bar, labels: bar.domain.map(value => format(axis, value)) };
  });
}

/** One normalized axis position and the value passed to the user's formatter. */
export interface Tick {
  readonly position: number;
  readonly label: string;
  readonly offset?: number;
  readonly context?: string;
}

/** Pixel metrics come from the chart's resolved font, never the number of marks. */
export interface TickMetrics {
  readonly measure: (text: string) => number;
  readonly height: number;
}

type FormattingApi = {
  i18n: {
    TimeZone: Pick<typeof dh.i18n.TimeZone, 'getTimeZone'>;
    DateTimeFormat: Pick<typeof dh.i18n.DateTimeFormat, 'format'>;
    NumberFormat: Pick<typeof dh.i18n.NumberFormat, 'format'>;
  };
};

/** Generate bounded, nice tick values in transformed space rather than per mark. */
export function axisTicks(
  axis: ChartAxis,
  format: (axis: ChartAxis, value: Scalar) => string,
  metrics?: TickMetrics
): Tick[] {
  const { scale } = axis;
  if (scale.empty === true) return [];
  const span = scale.max - scale.min;
  const horizontal = axis.dimension === 'x';
  const length = axis.viewport?.[horizontal ? 'width' : 'height'];
  if (length !== undefined && length <= 0) return [];
  const target =
    length === undefined
      ? 5
      : Math.max(1, Math.min(12, Math.round(length / (horizontal ? 80 : 40))));
  const rawStep = span / target;
  const magnitude = 10 ** Math.floor(Math.log10(rawStep));
  const ratio = rawStep / magnitude;
  const multiple = [1, 2, 5, 10].find(candidate => ratio <= candidate) ?? 10;
  const step = multiple * magnitude;
  const result: Tick[] = [];
  if (scale.type === 'category') {
    const skip = Math.max(1, Math.ceil(axis.categories.length / target));
    for (let i = 0; i < axis.categories.length; i += skip) {
      const position = (i - Number(scale.origin) - scale.min) / span;
      if (position >= 0 && position <= 1) {
        result.push({ position, label: axis.categories[i] });
      }
    }
    return fitTicks(result, axis, metrics);
  }
  if (!Number.isFinite(step) || step <= 0) return result;
  const display = defaultTickFormat(axis, step, format);
  // Align ordinary numeric ticks to absolute nice values, not the padded data origin.
  let origin = 0;
  if (scale.type === 'linear' && typeof scale.origin === 'number') {
    origin = scale.origin;
  } else if (
    scale.type !== 'log' &&
    typeof scale.origin === 'bigint' &&
    step >= 1 &&
    Number.isSafeInteger(step)
  ) {
    origin = Number(scale.origin % BigInt(step));
  }
  const first = Math.ceil((scale.min + origin) / step);
  const last = Math.floor((scale.max + origin) / step);
  for (let index = first; index <= last && result.length < 12; index += 1) {
    const value = index * step - origin;
    result.push({
      position: (value - scale.min) / span,
      label: format(display, wallValue(scale, scaleValue(scale, value))),
    });
  }
  const fitted = fitTicks(result, axis, metrics);
  if (
    fitted.length > 0 &&
    scale.type === 'time' &&
    axis.options.tick_format === undefined &&
    !/LocalDate|LocalTime/.test(scale.dtype)
  ) {
    const firstTick = fitted[0];
    const context = format(
      { ...axis, options: { ...axis.options, tick_format: 'yyyy-MM-dd z' } },
      wallValue(scale, scaleValue(scale, scale.min + firstTick.position * span))
    );
    fitted[0] = {
      ...firstTick,
      context:
        metrics !== undefined &&
        length !== undefined &&
        metrics.measure(context) * 0.85 > length
          ? undefined
          : context,
    };
  }
  return fitted;
}

/** Short axis-only defaults leave user formats and full-precision hover untouched. */
function defaultTickFormat(
  axis: ChartAxis,
  step: number,
  format: (axis: ChartAxis, value: Scalar) => string
): ChartAxis {
  if (axis.options.tick_format !== undefined) return axis;
  const { scale } = axis;
  let pattern: string;
  if (scale.type === 'time') {
    const span = scale.max - scale.min;
    if (scale.dtype.includes('LocalDate')) pattern = 'yyyy-MM-dd';
    else if (span >= 86400000000000) pattern = 'MM-dd HH:mm';
    else if (step >= 60000000000) pattern = 'HH:mm';
    else if (step >= 1000000000) pattern = 'HH:mm:ss';
    else {
      const digits = Math.min(9, Math.max(1, Math.ceil(9 - Math.log10(step))));
      pattern = `HH:mm:ss.${'S'.repeat(digits)}`;
    }
    if (span < 86400000000000 && !/LocalDate|LocalTime/.test(scale.dtype)) {
      const dateAxis = {
        ...axis,
        options: { ...axis.options, tick_format: 'yyyy-MM-dd' },
      };
      if (
        format(dateAxis, wallValue(scale, scaleValue(scale, scale.min))) !==
        format(dateAxis, wallValue(scale, scaleValue(scale, scale.max)))
      ) {
        pattern = `MM-dd ${pattern}`;
      }
    }
  } else {
    if (scale.type !== 'linear' || typeof scale.origin === 'bigint') {
      return axis;
    }
    const digits = Math.max(0, Math.min(12, -Math.floor(Math.log10(step))));
    pattern = `#,##0${digits === 0 ? '' : `.${'#'.repeat(digits)}`}`;
  }
  return { ...axis, options: { ...axis.options, tick_format: pattern } };
}

/** Drop colliding labels using measured text; positions still describe exact data ticks. */
function fitTicks(
  ticks: Tick[],
  axis: ChartAxis,
  metrics?: TickMetrics
): Tick[] {
  if (metrics === undefined || axis.viewport === undefined) return ticks;
  const horizontal = axis.dimension === 'x';
  const length = axis.viewport[horizontal ? 'width' : 'height'];
  let end = -Infinity;
  return ticks.flatMap(tick => {
    const extent = horizontal ? metrics.measure(tick.label) : metrics.height;
    const center = tick.position * length;
    const start = Math.max(0, Math.min(length - extent, center - extent / 2));
    if (start < end + 8 || extent > length) return [];
    end = start + extent;
    return [{ ...tick, offset: horizontal ? start + extent / 2 - center : 0 }];
  });
}

/** Format exact data through Deephaven i18n, respecting the host's user settings. */
export function tickFormatter(
  api: FormattingApi,
  timeZone: string,
  datePattern: string,
  decimalPattern: string,
  integerPattern: string
): (axis: ChartAxis, value: Scalar) => string {
  return (axis, value) => {
    const configured = axis.options.tick_format;
    if (configured !== undefined && typeof configured !== 'string') {
      throw new Error('INVALID_TICK_FORMAT: expected a string');
    }
    if (axis.scale.type === 'time') {
      const integer =
        typeof value === 'bigint' ? value : BigInt(Math.round(value));
      const { dtype } = axis.scale;
      const nanos = dtype.includes('LocalDate')
        ? integer * BigInt('86400000000000')
        : integer;
      let pattern = datePattern;
      if (dtype.includes('LocalDate')) pattern = 'yyyy-MM-dd';
      else if (dtype.includes('LocalTime')) pattern = 'HH:mm:ss.SSSSSSSSS';
      pattern = configured ?? pattern;
      return api.i18n.DateTimeFormat.format(
        pattern,
        nanos.toString(),
        dtype.includes('LocalDate') || dtype.includes('LocalTime')
          ? api.i18n.TimeZone.getTimeZone('UTC')
          : api.i18n.TimeZone.getTimeZone(timeZone)
      );
    }
    // Tick values use doubles only after origin subtraction; format huge integer
    // ticks as strings so labels cannot pretend a rounded value is exact.
    if (
      typeof value === 'bigint' &&
      configured === undefined &&
      (value > BigInt(Number.MAX_SAFE_INTEGER) ||
        value < BigInt(Number.MIN_SAFE_INTEGER))
    ) {
      return value.toString();
    }
    return api.i18n.NumberFormat.format(
      configured ??
        (typeof value === 'bigint' ? integerPattern : decimalPattern),
      Number(value)
    );
  };
}
