import type { FilterColumn } from '../model/ViewMessages';

/** One dashboard input filter (the iris-grid `InputFilter` shape) targeting a column. */
export interface InputFilterValue {
  readonly name: string;
  readonly type: string;
  readonly value: string;
}

/** One linked value per column, as selected in a linked source table; null matches null cells. */
export type LinkValues = ReadonlyMap<string, string | null>;

/**
 * Convert one value delivered by the dashboard linker to filter-message text.
 *
 * Deephaven `LongWrapper`/`DateWrapper` objects stringify their exact int64 (Instants as
 * epoch nanoseconds) through `valueOf`, so precision survives beyond 2^53.
 */
export function linkValueText(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === 'object' && 'valueOf' in value) {
    return String((value as { valueOf: () => unknown }).valueOf());
  }
  return String(value);
}

/**
 * Merge dashboard filter sources into the complete FILTER value set for this figure.
 *
 * Only declared columns are sent. A linked value overrides an input filter on the same
 * column; removing the link falls back to the input filter. Empty input text is unset.
 */
export function mergeFilterValues(
  columns: readonly FilterColumn[],
  inputs: readonly InputFilterValue[],
  links: LinkValues
): Record<string, string | null> {
  const declared = new Set(columns.map(column => column.name));
  const result: Record<string, string | null> = {};
  inputs.forEach(input => {
    if (declared.has(input.name) && input.value !== '') {
      result[input.name] = input.value;
    }
  });
  links.forEach((value, name) => {
    if (declared.has(name)) result[name] = value;
  });
  return result;
}
