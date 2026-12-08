/* eslint-disable no-continue -- Ignore axes absent from or incompatible with the current figure. */
import type { SonarRenderer } from '../render/SonarRenderer';
import { scaleValue } from '../render/AxisScale';
import { wallValue } from '../render/CalendarScale';
import {
  streamingEnabled,
  updateStreaming,
  windowSpan,
} from '../render/StreamingAxis';

export type NavigationMode = 'pan' | 'zoom' | 'select';

/** JSON-safe panel state preserves exact integer origins without storing data rows. */
export interface ViewState {
  axes: Record<string, { origin: string | number; min: number; max: number }>;
  hidden: string[];
  mode: NavigationMode;
  streaming?: Record<string, { enabled: boolean; window?: string | number }>;
}

/** Narrow persisted JSON at the panel boundary instead of trusting layout state. */
export function parseViewState(value: unknown): ViewState | undefined {
  if (value === undefined) return undefined;
  if (
    value === null ||
    typeof value !== 'object' ||
    !('axes' in value) ||
    value.axes === null ||
    typeof value.axes !== 'object' ||
    Array.isArray(value.axes) ||
    !('hidden' in value) ||
    !Array.isArray(value.hidden) ||
    value.hidden.some(id => typeof id !== 'string') ||
    !('mode' in value) ||
    (value.mode !== 'pan' && value.mode !== 'zoom' && value.mode !== 'select')
  ) {
    throw new Error('INVALID_VIEW_STATE: malformed saved view');
  }
  const axes = new Map<string, ViewState['axes'][string]>();
  for (const [id, axis] of Object.entries(value.axes)) {
    if (
      axis === null ||
      typeof axis !== 'object' ||
      !('origin' in axis) ||
      (typeof axis.origin !== 'string' && typeof axis.origin !== 'number') ||
      !('min' in axis) ||
      typeof axis.min !== 'number' ||
      !('max' in axis) ||
      typeof axis.max !== 'number'
    ) {
      throw new Error('INVALID_VIEW_STATE: invalid saved axis');
    }
    axes.set(id, { origin: axis.origin, min: axis.min, max: axis.max });
  }
  const streaming: ViewState['streaming'] = {};
  if ('streaming' in value && value.streaming !== undefined) {
    if (
      value.streaming === null ||
      typeof value.streaming !== 'object' ||
      Array.isArray(value.streaming)
    ) {
      throw new Error('INVALID_VIEW_STATE: invalid streaming state');
    }
    for (const [id, state] of Object.entries(value.streaming)) {
      if (
        state === null ||
        typeof state !== 'object' ||
        !('enabled' in state) ||
        typeof state.enabled !== 'boolean'
      ) {
        throw new Error('INVALID_VIEW_STATE: invalid streaming axis');
      }
      const span = 'window' in state ? state.window : undefined;
      if (span !== undefined) windowSpan(span);
      streaming[id] = {
        enabled: state.enabled,
        ...(typeof span === 'number' || typeof span === 'string'
          ? { window: span }
          : {}),
      };
    }
  }
  return {
    axes: Object.fromEntries(axes),
    hidden: value.hidden,
    mode: value.mode,
    ...(Object.keys(streaming).length > 0 ? { streaming } : {}),
  };
}

/** Snapshot only manual ranges; automatic axes keep following future data. */
export function viewState(
  renderer: SonarRenderer,
  mode: NavigationMode
): ViewState {
  const axes = new Map<string, ViewState['axes'][string]>();
  for (const [id, axis] of renderer.axes) {
    if (axis.manual !== undefined) {
      const { origin, min, max } = axis.manual;
      axes.set(id, {
        origin: typeof origin === 'bigint' ? String(origin) : origin,
        min,
        max,
      });
    }
  }
  const streaming: NonNullable<ViewState['streaming']> = {};
  for (const [id, axis] of renderer.axes) {
    if (!streamingEnabled(axis)) continue;
    streaming[id] = {
      enabled: axis.following === true,
      ...(axis.window === undefined
        ? {}
        : {
            window:
              typeof axis.window === 'bigint'
                ? String(axis.window)
                : axis.window,
          }),
    };
  }
  return {
    axes: Object.fromEntries(axes),
    hidden: [...renderer.hidden],
    mode,
    ...(Object.keys(streaming).length > 0 ? { streaming } : {}),
  };
}

/** Restore compatible axes only and reject corrupt saved ranges explicitly. */
export function restoreView(renderer: SonarRenderer, state: ViewState): void {
  for (const [id, saved] of Object.entries(state.streaming ?? {})) {
    const axis = renderer.axes.get(id);
    if (axis === undefined || !streamingEnabled(axis)) continue;
    const span =
      saved.window === undefined ? undefined : windowSpan(saved.window);
    if (
      span !== undefined &&
      span !== 'all' &&
      (typeof span === 'bigint') !== (axis.automatic.type === 'time')
    ) {
      continue;
    }
    axis.following = saved.enabled;
    axis.window = span;
    axis.manual = undefined;
    updateStreaming(axis, axis.fitted ?? axis.automatic);
  }
  for (const [id, saved] of Object.entries(state.axes)) {
    const axis = renderer.axes.get(id);
    if (axis === undefined) continue;
    if (
      !Number.isFinite(saved.min) ||
      !Number.isFinite(saved.max) ||
      saved.min >= saved.max ||
      (typeof saved.origin !== 'string' && typeof saved.origin !== 'number') ||
      (typeof saved.origin === 'number' && !Number.isFinite(saved.origin)) ||
      (typeof saved.origin === 'string' && !/^-?\d+$/.test(saved.origin))
    ) {
      throw new Error('INVALID_VIEW_STATE: invalid saved axis');
    }
    if (
      (typeof saved.origin === 'string') !==
      (typeof axis.automatic.origin === 'bigint')
    ) {
      continue;
    }
    axis.manual = {
      ...axis.automatic,
      ...saved,
      origin:
        typeof saved.origin === 'string' ? BigInt(saved.origin) : saved.origin,
    };
  }
  if (state.hidden.some(id => typeof id !== 'string')) {
    throw new Error('INVALID_VIEW_STATE: invalid hidden groups');
  }
  renderer.hidden.clear();
  state.hidden.forEach(id => renderer.hidden.add(id));
}

/** Convert active transformed ranges to exact JSON values for relayout/select events. */
export function axisRanges(
  renderer: SonarRenderer,
  pane?: string
): Record<string, (number | string)[]> {
  return Object.fromEntries(
    [...(pane === undefined ? renderer.axes : renderer.axesForPane(pane))]
      .filter(([, axis]) => (axis.manual ?? axis.automatic).empty !== true)
      .map(([id, axis]) => {
        const scale = axis.manual ?? axis.automatic;
        return [
          id,
          [scaleValue(scale, scale.min), scaleValue(scale, scale.max)].map(
            value => {
              const wall = wallValue(scale, value);
              return typeof wall === 'bigint' ? String(wall) : wall;
            }
          ),
        ];
      })
  );
}
