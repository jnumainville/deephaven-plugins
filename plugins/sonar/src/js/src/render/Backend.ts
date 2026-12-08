import type { ArenaChanges, MarkArena } from '../model/MarkArena';
import type { Channel } from '../spec/sonar-spec';
import type { AxisScale } from './AxisScale';
import type { StyleEncoding } from './StyleEncoding';

export type Color = readonly [number, number, number, number];

/** Fully resolved theme; no CSS parsing or DOM access belongs in a backend. */
export interface SonarTheme {
  readonly background: Color;
  readonly grid: string;
  readonly foreground: string;
  readonly palette: readonly Color[];
  readonly lineWidth: number;
  readonly pointRadius: number;
  readonly font: string;
  readonly positive?: Color;
  readonly negative?: Color;
  readonly resolveColor?: (value: string) => Color;
  readonly resolveSymbol?: (path: string) => Float32Array;
  readonly resolveText?: (text: string, font: string) => TextMask;
}

/** Browser-shaped label coverage; workers can provide the same rasterization seam. */
export interface TextMask {
  readonly width: number;
  readonly height: number;
  readonly scale: number;
  readonly pixels: Uint8Array;
}

/** A source-ordered group of lines or points using stable arena slot addresses. */
export interface DrawGroup {
  readonly id: string;
  readonly layer: number;
  readonly point: boolean;
  readonly palette: number;
  readonly slots: readonly number[];
  readonly mark?: string;
  readonly shape?: string;
  readonly mode?: string;
  readonly group?: bigint;
  readonly grouped?: boolean;
}

/** One layer's coordinate bindings; category ids have already been positioned. */
export interface Coordinates {
  readonly x: Channel;
  readonly y: Channel;
  readonly xCategories: ReadonlyMap<bigint, number>;
  readonly yCategories: ReadonlyMap<bigint, number>;
  readonly extra?: Readonly<Record<string, Channel>>;
  readonly cellWidth?: number;
  readonly cellHeight?: number;
  readonly horizontal?: boolean;
  readonly style?: StyleEncoding;
}

/** Layout is expressed in physical pixels so a worker can render without DOM. */
export interface Viewport {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

/** One layer draw with resolved transforms; geometry lives in persistent GPU buffers. */
export interface LayerFrame {
  readonly layer: number;
  readonly x: AxisScale;
  readonly y: AxisScale;
  readonly viewport: Viewport;
  readonly clips?: readonly Viewport[];
  readonly hidden?: ReadonlySet<string>;
  readonly highlighted?: ReadonlySet<string>;
  readonly dimOpacity?: number;
  readonly styleSlots?: ReadonlyMap<bigint, number>;
  readonly selected?: ReadonlySet<number>;
}

/** Narrow rendering seam shared by the GPU implementation and deterministic tests. */
export interface Backend {
  pick?: (x: number, y: number) => Promise<number | undefined>;
  sync: (
    arena: MarkArena,
    changes: ArenaChanges,
    coordinates: ReadonlyMap<number, Coordinates>,
    groups: readonly DrawGroup[],
    categoriesChanged: boolean
  ) => void;
  draw: (
    width: number,
    height: number,
    layers: readonly LayerFrame[],
    theme: SonarTheme,
    pixelRatio: number
  ) => void;
  dispose: () => void;
}
