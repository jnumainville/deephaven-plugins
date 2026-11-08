import type { dh } from '@deephaven/jsapi-types';
import type { ChartAxis, SonarRenderer } from '../render/SonarRenderer';
import { makeScale, scaleValue } from '../render/AxisScale';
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
  format: (axis: ChartAxis, value: Scalar) => string
): Tick[] {
  const { scale } = axis;
  const span = scale.max - scale.min;
  const rawStep = span / 5;
  const magnitude = 10 ** Math.floor(Math.log10(rawStep));
  const ratio = rawStep / magnitude;
  const multiple = [1, 2, 5, 10].find(candidate => ratio <= candidate) ?? 10;
  const step = multiple * magnitude;
  const result: Tick[] = [];
  if (scale.type === 'category') {
    const skip = Math.max(1, Math.ceil(axis.categories.length / 8));
    for (let i = 0; i < axis.categories.length; i += skip) {
      const position = (i - Number(scale.origin) - scale.min) / span;
      if (position >= 0 && position <= 1) {
        result.push({ position, label: axis.categories[i] });
      }
    }
    return result;
  }
  if (!Number.isFinite(step) || step <= 0) return result;
  const first = Math.ceil(scale.min / step);
  const last = Math.floor(scale.max / step);
  for (let index = first; index <= last && result.length < 12; index += 1) {
    const value = index * step;
    result.push({
      position: (value - scale.min) / span,
      label: format(axis, scaleValue(scale, value)),
    });
  }
  return result;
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
