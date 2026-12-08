import type { Coordinates, LayerFrame, SonarTheme } from './Backend';
import type { GroupResources } from './GroupResources';
import type { GpuStyles } from './GpuStyles';
import { markKind, primitiveCount, writeAxis } from './MarkProgram';
import { writeStyleUniforms } from './StyleUniforms';

/** Share the visible pass transforms/styles with the lazy integer pick pass. */
export function groupUniforms(
  group: GroupResources,
  coordinates: Coordinates,
  frame: LayerFrame,
  theme: SonarTheme,
  pixelRatio: number,
  resource: GpuStyles | undefined,
  peerCount: number,
  groupIndex: number
): number {
  const floats = new Float32Array(group.data);
  const integers = new Uint32Array(group.data);
  writeAxis(floats, integers, 0, frame.x);
  writeAxis(floats, integers, 8, frame.y);
  floats.set(
    [
      frame.viewport.width,
      frame.viewport.height,
      theme.lineWidth * pixelRatio,
      theme.pointRadius * pixelRatio,
    ],
    16
  );
  writeStyleUniforms(
    floats,
    integers,
    group.description,
    coordinates,
    theme,
    pixelRatio,
    resource,
    frame.styleSlots?.get(group.description.group ?? BigInt(0))
  );
  if (
    frame.highlighted !== undefined &&
    !frame.highlighted.has(group.description.id)
  ) {
    floats[72] *= frame.dimOpacity ?? 0.3;
  }
  integers[24] = coordinates.x.type === 'i64' ? 1 : 0;
  integers[25] = coordinates.y.type === 'i64' ? 1 : 0;
  integers[26] = markKind(group.description.mark, group.description.point);
  integers[27] = ['linear', 'hv', 'vh', 'hvh', 'spline'].indexOf(
    group.description.shape ?? 'linear'
  );
  const grouped =
    group.description.mark === 'bar' && group.description.mode === 'group';
  floats.set(
    [
      coordinates.cellWidth ?? 1,
      coordinates.cellHeight ?? 1,
      grouped ? peerCount : 1,
      grouped ? groupIndex : 0,
    ],
    28
  );
  const { extra } = coordinates;
  integers.set(
    [
      extra?.x2?.type === 'i64' ? 1 : 0,
      (extra?.y2 ?? extra?.low)?.type === 'i64' ? 1 : 0,
      extra?.x2 === undefined ? 0 : 1,
      extra?.y2 === undefined && extra?.low === undefined ? 0 : 1,
    ],
    32
  );
  integers[36] = coordinates.horizontal === true ? 1 : 0;
  integers[37] = primitiveCount(
    group.description.mark,
    group.description.shape
  );
  integers[44] = extra?.color?.type === 'i64' ? 1 : 0;
  integers[45] = group.description.mark === 'heatmap' ? 1 : 0;
  integers[46] = extra?.open?.type === 'i64' ? 1 : 0;
  integers[47] = extra?.close?.type === 'i64' ? 1 : 0;
  integers.set(
    [group.geometry.capacity, group.geometry.start, group.geometry.count],
    48
  );
  integers[51] = frame.selected === undefined ? 0 : 1;
  integers[76] = resource?.textOffset ?? 0;
  const gradient = coordinates.style?.layer.options.fill_gradient;
  integers[77] = resource?.gradientOffset ?? 0;
  integers[78] = Array.isArray(gradient) ? gradient.length : 0;
  integers[79] = ['up', 'down', 'left', 'right'].indexOf(
    String(coordinates.style?.layer.options.fill_gradient_direction ?? 'up')
  );
  return integers[37];
}
