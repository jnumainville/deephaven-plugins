import { getOrThrow } from '@deephaven/utils';
import type { Layout, Spec } from '../spec/sonar-spec';
import type { Viewport } from './Backend';

/** Place recursive weighted branches in CSS pixels; overlays retain source order. */
export function paneLayout(
  spec: Spec,
  bounds: Viewport
): Map<string, Viewport> {
  const panes = new Map(spec.panes.map(pane => [pane.id, pane]));
  const result = new Map<string, Viewport>();
  const visit = (node: Layout, area: Viewport): void => {
    if (node.kind === 'pane') {
      if (node.pane === null) throw new Error('INVALID_LAYOUT: missing pane');
      const pane = getOrThrow(panes, node.pane);
      const rect =
        pane.options.rect ??
        (spec.panes.length === 1 ? spec.options.rect : undefined);
      if (rect === undefined) {
        result.set(pane.id, area);
      } else {
        if (
          !Array.isArray(rect) ||
          rect.length !== 4 ||
          rect.some(
            value => typeof value !== 'number' || !Number.isFinite(value)
          ) ||
          typeof rect[0] !== 'number' ||
          typeof rect[1] !== 'number' ||
          typeof rect[2] !== 'number' ||
          typeof rect[3] !== 'number' ||
          rect[0] < 0 ||
          rect[1] < 0 ||
          rect[2] <= 0 ||
          rect[3] <= 0 ||
          rect[0] + rect[2] > 1 ||
          rect[1] + rect[3] > 1
        ) {
          throw new Error(
            'INVALID_LAYOUT: rect requires in-bounds [x, y, width, height] fractions'
          );
        }
        result.set(pane.id, {
          x: bounds.x + rect[0] * bounds.width,
          y: bounds.y + rect[1] * bounds.height,
          width: rect[2] * bounds.width,
          height: rect[3] * bounds.height,
        });
      }
      return;
    }
    if (
      node.pane !== null ||
      node.children.length === 0 ||
      (node.weights.length > 0 &&
        (node.weights.length !== node.children.length ||
          node.weights.some(weight => !Number.isFinite(weight) || weight <= 0)))
    ) {
      throw new Error(
        'INVALID_LAYOUT: branches require children and matching positive weights'
      );
    }
    const weights =
      node.weights.length === 0 ? node.children.map(() => 1) : node.weights;
    const sum = weights.reduce((total, weight) => total + weight, 0);
    let offset = 0;
    node.children.forEach((child, i) => {
      const fraction = weights[i] / sum;
      let next = area;
      if (node.kind === 'vstack') {
        next = {
          ...area,
          y: area.y + offset * area.height,
          height: fraction * area.height,
        };
      } else if (node.kind === 'hstack') {
        next = {
          ...area,
          x: area.x + offset * area.width,
          width: fraction * area.width,
        };
      }
      visit(child, next);
      offset += fraction;
    });
  };
  visit(spec.layout, bounds);
  return result;
}

/** Preserve historical single-pane axis keys; scope every multi-pane identity exactly. */
export function paneAxisKey(spec: Spec, pane: string, name: string): string {
  return spec.panes.length === 1 ? name : JSON.stringify([pane, name]);
}

/** Only explicitly positioned panes are opaque; ordinary superimposed trees stay transparent. */
export function paneOcclusions(
  spec: Spec,
  areas: Map<string, Viewport>
): Map<string, Viewport[]> {
  const entries = [...areas];
  const insets = new Set(
    spec.panes
      .filter(pane => pane.options.rect !== undefined)
      .map(pane => pane.id)
  );
  return new Map(
    entries.map(([id], index) => [
      id,
      entries
        .slice(index + 1)
        .filter(([pane]) => insets.has(pane))
        .map(([, area]) => area),
    ])
  );
}

/** Split visible rectangles around opaque insets without copying mark data or adding canvases. */
export function uncovered(
  area: Viewport,
  covers: readonly Viewport[]
): Viewport[] {
  return covers.reduce<Viewport[]>(
    (areas, cover) =>
      areas.flatMap(value => {
        const left = Math.max(value.x, cover.x);
        const top = Math.max(value.y, cover.y);
        const right = Math.min(value.x + value.width, cover.x + cover.width);
        const bottom = Math.min(value.y + value.height, cover.y + cover.height);
        if (left >= right || top >= bottom) return [value];
        return [
          { x: value.x, y: value.y, width: value.width, height: top - value.y },
          {
            x: value.x,
            y: bottom,
            width: value.width,
            height: value.y + value.height - bottom,
          },
          { x: value.x, y: top, width: left - value.x, height: bottom - top },
          {
            x: right,
            y: top,
            width: value.x + value.width - right,
            height: bottom - top,
          },
        ].filter(rect => rect.width > 0 && rect.height > 0);
      }),
    [area]
  );
}
