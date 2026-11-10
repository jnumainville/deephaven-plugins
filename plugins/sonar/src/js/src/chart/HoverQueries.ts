/* eslint-disable no-continue -- Skip inactive groups/channels in bounded hot loops. */
import { getOrThrow } from '@deephaven/utils';
import type { ArenaChanges, MarkArena } from '../model/MarkArena';
import type { KeyIndex } from '../model/KeyIndex';
import type { SonarRenderer } from '../render/SonarRenderer';
import type { SonarTheme } from '../render/Backend';
import { rampColor } from '../render/StyleScales';
import { XHoverIndex } from '../render/XHoverIndex';
import { channelReader } from '../render/values';
import { scaleValue } from '../render/AxisScale';
import type { WebGpuBackend } from '../render/WebGpuBackend';
import type { TickFormatter } from './ChartController';
import type { PerformanceMonitor } from '../model/PerformanceMonitor';
import { hitValues, type HitResult } from './HitValues';

/** Separate asynchronous index/pick ownership from DOM pointer and tooltip state. */
export class HoverQueries {
  theme?: SonarTheme;

  private readonly indices = new Map<string, XHoverIndex>();

  private enabled = false;

  private closed = false;

  constructor(
    private readonly renderer: () => SonarRenderer | undefined,
    private readonly backend: () => WebGpuBackend | undefined,
    private readonly arena: MarkArena,
    private readonly keys: KeyIndex,
    private readonly format: () => TickFormatter,
    private readonly onError: (error: Error) => void,
    private readonly refreshed: () => void,
    private readonly monitor: PerformanceMonitor
  ) {}

  sync(changes: ArenaChanges): void {
    const renderer = this.renderer();
    if (!this.enabled || renderer === undefined) return;
    const dirty = new Set(changes.groups);
    const layers = getOrThrow(this.arena.columns, 'Layer');
    const ids = getOrThrow(this.arena.columns, 'GroupId');
    const levels = getOrThrow(this.arena.columns, 'Lod');
    for (const layer of renderer.layers.values()) {
      const { x } = layer.channels;
      if (x === undefined) continue;
      const names =
        x.type === 'i64' ? [`${x.slot}Hi`, `${x.slot}Lo`] : [x.slot];
      for (const name of names) {
        for (const range of changes.columns.get(name) ?? []) {
          for (let slot = range.start; slot < range.end; slot += 1) {
            if (Number(layers[slot]) === layer.id) {
              dirty.add(`${layer.id}/${levels[slot]}/${ids[slot]}`);
            }
          }
        }
      }
      if (x.type === 'cat') {
        for (const group of renderer.groups.values()) {
          if (group.layer === layer.id) dirty.add(group.id);
        }
      }
    }
    this.build(dirty);
  }

  private build(dirty: ReadonlySet<string>): void {
    const renderer = this.renderer();
    if (renderer === undefined) return;
    for (const id of dirty) {
      const group = renderer.groups.get(id);
      if (group === undefined || group.slots.length === 0) {
        this.indices.get(id)?.close();
        this.indices.delete(id);
        continue;
      }
      const layer = getOrThrow(renderer.layers, group.layer);
      const channel = layer.channels.x;
      if (channel === undefined) continue;
      const read = channelReader(this.arena, channel);
      const { positions } = renderer.layerAxis(layer.id, 'x');
      const index = this.indices.get(id) ?? new XHoverIndex();
      this.indices.set(id, index);
      index
        .build(group.slots, slot =>
          channel.type === 'cat'
            ? positions.get(BigInt(read(slot))) ?? NaN
            : read(slot)
        )
        .then(() => {
          if (!this.closed && index.ready) this.refreshed();
        })
        .catch(reason =>
          this.onError(
            reason instanceof Error ? reason : new Error(String(reason))
          )
        );
    }
  }

  hit(slot: number): HitResult | undefined {
    const renderer = this.renderer();
    if (renderer === undefined) return undefined;
    const layer = renderer.layers.get(
      Number(getOrThrow(this.arena.columns, 'Layer')[slot])
    );
    const hit =
      layer === undefined
        ? undefined
        : hitValues(
            slot,
            layer,
            this.arena,
            this.keys,
            new Map([
              [layer.x_axis, renderer.layerAxis(layer.id, 'x')],
              [layer.y_axis, renderer.layerAxis(layer.id, 'y')],
            ]),
            renderer
              .chartAxes()
              .filter(axis => axis.pane === renderer.paneLayers.get(layer.id))
              .map(axis => ({ ...axis, id: axis.name ?? axis.id })),
            this.format(),
            renderer.paneLayers.get(layer.id)
          );
    if (hit === undefined || layer === undefined || this.theme === undefined) {
      return hit;
    }
    const style = renderer.styles.get(layer.id);
    const id = BigInt(hit.groupId);
    let color =
      style?.color(slot, id, this.theme) ??
      this.theme.palette[
        (renderer.assignments.slots.get(id) ?? 0) % this.theme.palette.length
      ];
    const gradient = layer.options.fill_gradient;
    if (
      Array.isArray(gradient) &&
      gradient.every(stop => typeof stop === 'string')
    ) {
      const direction = layer.options.fill_gradient_direction ?? 'up';
      let fraction = hit.x;
      if (direction === 'up') fraction = 1;
      else if (direction === 'down') fraction = 0;
      else if (direction === 'left') fraction = 1 - hit.x;
      const fill = rampColor(gradient, fraction, this.theme);
      color = [fill[0], fill[1], fill[2], fill[3] * color[3]];
    }
    const level = Number(getOrThrow(this.arena.columns, 'Lod')[slot]);
    const first =
      renderer.groups.get(`${layer.id}/${level}/${id}`)?.slots[0] ?? slot;
    return {
      ...hit,
      swatch: {
        color: `rgba(${color
          .slice(0, 3)
          .map(value => Math.round(value * 255))
          .join(',')},${color[3]})`,
        mark: layer.mark,
        symbol:
          layer.mark === 'scatter' || layer.mark === 'marker'
            ? String(style?.group('symbol', id, first) ?? 'circle')
            : undefined,
      },
    };
  }

  async closest(
    x: number,
    y: number,
    ratio: number
  ): Promise<readonly HitResult[]> {
    const { revision } = this.arena;
    const started = performance.now();
    const slot = await this.backend()?.pick(x * ratio, y * ratio);
    this.monitor.record('gpu_pick', performance.now() - started);
    if (this.closed || revision !== this.arena.revision || slot === undefined) {
      return [];
    }
    const hit = this.hit(slot);
    return hit === undefined ? [] : [hit];
  }

  /** One binary search per visible group; no full-table scans during pointer motion. */
  x(
    x: number,
    y: number,
    unified: boolean,
    width: number,
    height: number,
    pane?: string
  ): readonly HitResult[] {
    const renderer = this.renderer();
    if (renderer === undefined) return [];
    if (!this.enabled) {
      this.enabled = true;
      this.build(new Set(renderer.groups.keys()));
    }
    const hits: HitResult[] = [];
    for (const group of renderer.groups.values()) {
      if (renderer.hidden.has(group.id)) continue;
      const layer = getOrThrow(renderer.layers, group.layer);
      if (pane !== undefined && renderer.paneLayers.get(layer.id) !== pane) {
        continue;
      }
      const axis = renderer.layerAxis(layer.id, 'x');
      const scale = axis.manual ?? axis.automatic;
      const target = scaleValue(scale, scale.min + x * (scale.max - scale.min));
      const candidates = this.indices.get(group.id)?.query(target) ?? [];
      let nearest: HitResult | undefined;
      let distance = Infinity;
      for (const slot of candidates) {
        const hit = this.hit(slot);
        if (
          hit === undefined ||
          hit.x < 0 ||
          hit.x > 1 ||
          hit.y < 0 ||
          hit.y > 1
        ) {
          continue;
        }
        const score =
          Math.abs(hit.x - x) * width + Math.abs(hit.y - y) * 0.000001;
        if (score < distance) {
          distance = score;
          nearest = hit;
        }
      }
      if (nearest !== undefined) hits.push(nearest);
    }
    if (unified) return hits;
    hits.sort(
      (a, b) =>
        Math.hypot((a.x - x) * width, (a.y - y) * height) -
        Math.hypot((b.x - x) * width, (b.y - y) * height)
    );
    return hits.slice(0, 1);
  }

  get loading(): boolean {
    return [...this.indices.values()].some(index => !index.ready);
  }

  close(): void {
    this.closed = true;
    this.indices.forEach(index => index.close());
    this.indices.clear();
  }
}
