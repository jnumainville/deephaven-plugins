import type { SonarRenderer } from '../render/SonarRenderer';
import type { SonarTheme } from '../render/Backend';
import type { KeyIndex } from '../model/KeyIndex';
import type { Spec } from '../spec/sonar-spec';
import { styleColor } from '../render/StyleScales';
import type { HitResult } from './HitValues';
import type { LegendItem } from './ChartInteractions';
import type { TickFormatter } from './ChartController';

const GRADIENT_DIRECTIONS: Readonly<Record<string, string>> = {
  up: 'top',
  down: 'bottom',
  left: 'left',
  right: 'right',
};

/** Read only per-group descriptors; no legend statistic scans of mark data. */
export function legendState(
  renderer: SonarRenderer,
  keys: KeyIndex,
  spec: Spec | undefined,
  theme: SonarTheme,
  hit: (slot: number) => HitResult | undefined,
  format: TickFormatter
): readonly LegendItem[] {
  return [...renderer.groups.values()]
    .filter(
      group =>
        group.slots.length > 0 &&
        renderer.layers.get(group.layer)?.options.show_legend !== false
    )
    .map(group => {
      const layer = renderer.layers.get(group.layer);
      const id = group.group ?? BigInt(0);
      const entry = keys.group(group.layer, id);
      const style = renderer.styles.get(group.layer);
      const color = style?.group('color', id, group.slots[0]);
      const rowColor =
        layer?.channels.color !== undefined &&
        style?.override('color', id) !== true
          ? style?.row(group.slots[0], theme)
          : undefined;
      let rgba =
        typeof color === 'string'
          ? styleColor(color, theme)
          : theme.palette[
              style?.automatic('color') === false
                ? 0
                : (renderer.assignments.slots.get(id) ?? 0) %
                  theme.palette.length
            ];
      if (rowColor !== undefined && rowColor[3] >= 0) {
        rgba = [rowColor[0], rowColor[1], rowColor[2], rowColor[3]];
      }
      const groupValues = Object.fromEntries(
        (layer?.by ?? []).map((name, i) => [name, entry?.by[i] ?? null])
      );
      const gradient = layer?.options.fill_gradient;
      const fillBackground =
        Array.isArray(gradient) &&
        gradient.every(stop => typeof stop === 'string')
          ? `linear-gradient(to ${
              GRADIENT_DIRECTIONS[
                String(layer?.options.fill_gradient_direction ?? 'up')
              ]
            }, ${gradient.join(',')})`
          : undefined;
      const lastEnabled =
        spec?.options.last_value_labels ?? layer?.options.last_value_labels;
      const last =
        lastEnabled === true
          ? hit(group.slots[group.slots.length - 1])
          : undefined;
      const label = entry?.label;
      const stats: Record<string, string> = {};
      const requested =
        spec?.options.legend_stats ?? layer?.options.legend_stats ?? [];
      const axis = renderer
        .chartAxes()
        .find(
          a => layer !== undefined && a.id === renderer.axisKey(layer.id, 'y')
        );
      const displayed = Object.entries(entry?.stats ?? {}).filter(
        ([name]) => Array.isArray(requested) && requested.includes(name)
      );
      for (const [name, value] of displayed) {
        let raw: number | bigint = Number(value);
        if (axis?.scale.dtype === 'long' || axis?.scale.type === 'time') {
          if (/^[+-]?\d+$/.test(value)) raw = BigInt(value);
        }
        stats[name] =
          name !== 'count' && axis !== undefined && Number.isFinite(Number(raw))
            ? format(axis, raw)
            : value;
      }
      return {
        id: group.id,
        layer: group.layer,
        group: groupValues,
        label:
          label === undefined || label === ''
            ? layer?.channels.y?.column ??
              layer?.channels.high?.column ??
              `Layer ${group.layer + 1}`
            : label,
        color: `rgba(${rgba
          .slice(0, 3)
          .map(v => Math.round(v * 255))
          .join(',')},${rgba[3]})`,
        background:
          fillBackground ??
          (rowColor?.[3] === -2
            ? `linear-gradient(to right, ${style?.stops().join(',') ?? ''})`
            : undefined),
        swatch: layer?.mark,
        symbol:
          layer?.mark === 'scatter' || layer?.mark === 'marker'
            ? String(style?.group('symbol', id, group.slots[0]) ?? 'circle')
            : undefined,
        hidden: renderer.hidden.has(group.id),
        stats,
        last:
          last === undefined
            ? undefined
            : {
                y: last.y,
                pane: last.pane,
                label: last.labels.y ?? last.labels.high ?? '',
              },
      };
    });
}
