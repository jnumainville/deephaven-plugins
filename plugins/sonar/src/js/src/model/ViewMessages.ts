/** One column the figure accepts filter values on, as declared in Python. */
export interface FilterColumn {
  readonly name: string;
  /** Deephaven column type name, e.g. `java.lang.String`, `long`, `java.time.Instant`. */
  readonly type: string;
  /** Whether the figure shows no data until this column has a value. */
  readonly required: boolean;
}

/** Filter metadata and status for one connection. */
export interface FilterState {
  readonly columns: readonly FilterColumn[];
  /** Required columns still lacking a value; the server sends empty tables meanwhile. */
  readonly missing: readonly string[];
  /** The last rejected filter set, if the server refused it. */
  readonly error?: string;
}

/** One axis range bound: a number, or an epoch-nanosecond string for time axes. */
export type RangeBound = number | string;

/** A view-controller command pushed from a Python `sn.view` object. */
export type ViewAction =
  | {
      readonly action: 'range';
      readonly revision: number;
      readonly axis: string;
      readonly range:
        | { readonly min: RangeBound; readonly max: RangeBound }
        | 'auto';
    }
  | { readonly action: 'reset'; readonly revision: number }
  | {
      readonly action: 'follow';
      readonly revision: number;
      readonly axis: string | null;
      readonly enabled: boolean;
      readonly window?: string | number;
    }
  | {
      readonly action: 'hidden';
      readonly revision: number;
      readonly labels: readonly string[];
    }
  | {
      readonly action: 'search';
      readonly revision: number;
      readonly text: string;
    };

/** Narrow an unknown JSON value to a plain object. */
function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** Return `value` as a string array or throw a protocol error naming `what`. */
function strings(value: unknown, what: string): string[] {
  if (!Array.isArray(value) || value.some(item => typeof item !== 'string')) {
    throw new Error(`INVALID_MESSAGE: ${what} must be strings`);
  }
  return value as string[];
}

/** Read the optional filter fields of a FIGURE envelope. */
export function parseFilterState(
  message: Record<string, unknown>
): FilterState {
  const columns = message.filters ?? [];
  if (
    !Array.isArray(columns) ||
    columns.some(
      column =>
        !isObject(column) ||
        typeof column.name !== 'string' ||
        typeof column.type !== 'string' ||
        typeof column.required !== 'boolean'
    )
  ) {
    throw new Error('INVALID_MESSAGE: malformed filter columns');
  }
  return {
    columns: columns as FilterColumn[],
    missing: strings(message.missing ?? [], 'missing filters'),
  };
}

/** Check one axis bound is a finite number or an integer string. */
function isBound(value: unknown): value is RangeBound {
  return (
    (typeof value === 'number' && Number.isFinite(value)) ||
    (typeof value === 'string' && /^-?\d+$/.test(value))
  );
}

/** Read the range argument of a `range` action. */
function parseRange(
  value: unknown
): { min: RangeBound; max: RangeBound } | 'auto' {
  if (value === 'auto') return 'auto';
  if (!isObject(value) || !isBound(value.min) || !isBound(value.max)) {
    throw new Error('INVALID_MESSAGE: malformed view range');
  }
  return { min: value.min, max: value.max };
}

/** Validate one VIEW_ACTION message from the server. */
export function parseViewAction(message: Record<string, unknown>): ViewAction {
  const { revision, action, args } = message;
  if (!Number.isSafeInteger(revision) || !isObject(args)) {
    throw new Error('INVALID_MESSAGE: malformed VIEW_ACTION');
  }
  const base = { revision: revision as number };
  switch (action) {
    case 'range':
      if (typeof args.axis !== 'string') break;
      return {
        ...base,
        action,
        axis: args.axis,
        range: parseRange(args.range),
      };
    case 'reset':
      return { ...base, action };
    case 'follow':
      if (
        (args.axis !== null && typeof args.axis !== 'string') ||
        typeof args.enabled !== 'boolean' ||
        (args.window !== undefined &&
          typeof args.window !== 'string' &&
          typeof args.window !== 'number')
      ) {
        break;
      }
      return {
        ...base,
        action,
        axis: args.axis,
        enabled: args.enabled,
        window: args.window,
      };
    case 'hidden':
      return { ...base, action, labels: strings(args.labels, 'hidden labels') };
    case 'search':
      if (typeof args.text !== 'string') break;
      return { ...base, action, text: args.text };
    default:
  }
  throw new Error(`INVALID_MESSAGE: unsupported view action ${String(action)}`);
}
