import { assertNotNull, getOrThrow } from '@deephaven/utils';
import type { ArenaChanges, MarkArena } from '../model/MarkArena';
import type {
  Backend,
  Coordinates,
  DrawGroup,
  LayerFrame,
  SonarTheme,
} from './Backend';
import { GpuColumns } from './GpuColumns';
import {
  markKind,
  pipelineFor,
  primitiveCount,
  writeAxis,
} from './MarkProgram';
import { GroupGeometry } from './GroupGeometry';
import { FrameTimer } from './FrameTimer';
import type { PerformanceMonitor } from '../model/PerformanceMonitor';
import { GpuStyles } from './GpuStyles';
import { writeStyleUniforms } from './StyleUniforms';

interface GroupResources {
  description: DrawGroup;
  readonly geometry: GroupGeometry;
  readonly uniform: GPUBuffer;
  readonly data: ArrayBuffer;
  binding?: GPUBindGroup;
  styleBuffer?: GPUBuffer;
}

/** Persistent GPU buffers and vertex-pulled geometry; no DOM, CSS, or frame scheduler. */
export class WebGpuBackend implements Backend {
  private readonly columns: GpuColumns;

  private readonly groups = new Map<string, GroupResources>();

  private readonly bindings = new Map<
    number,
    { x: GPUBuffer; y: GPUBuffer; extra: GPUBuffer[]; coordinates: Coordinates }
  >();

  private readonly styles = new Map<number, GpuStyles>();

  private disposed = false;

  private timer?: FrameTimer;

  private timedFrame = false;

  /** Initialize figure-owned buffers after obtaining the page's shared pipeline. */
  private constructor(
    private readonly device: GPUDevice,
    private readonly context: GPUCanvasContext,
    private readonly format: GPUTextureFormat,
    private readonly pipeline: GPURenderPipeline
  ) {
    this.columns = new GpuColumns(device);
    context.configure({ device, format, alphaMode: 'premultiplied' });
  }

  /** Compile asynchronously so unsupported devices and WGSL errors reject explicitly. */
  static async create(
    device: GPUDevice,
    context: GPUCanvasContext,
    format: GPUTextureFormat,
    current: () => boolean = () => true
  ): Promise<WebGpuBackend> {
    const pipeline = await pipelineFor(device, format);
    if (!current()) {
      throw new Error('RENDERER_CLOSED: initialization cancelled');
    }
    return new WebGpuBackend(device, context, format, pipeline);
  }

  /** Upload changed coordinate ranges and rebuild geometry only for affected groups. */
  sync(
    arena: MarkArena,
    changes: ArenaChanges,
    coordinates: ReadonlyMap<number, Coordinates>,
    groups: readonly DrawGroup[],
    categoriesChanged: boolean
  ): void {
    if (this.disposed) {
      throw new Error('RENDERER_CLOSED: GPU resources released');
    }
    const resized = this.columns.resize(arena.active.length);
    const uploaded = new Map<string, GPUBuffer>();
    for (const [layer, value] of coordinates) {
      /** Reuse shared numeric slots; categorical positioning is layer/axis specific. */
      const upload = (dimension: 'x' | 'y'): GPUBuffer => {
        const channel = value[dimension];
        const id =
          channel.type === 'cat' ? `${layer}/${dimension}` : channel.slot;
        const cached = uploaded.get(id);
        if (cached !== undefined) return cached;
        const buffer = this.columns.sync(
          id,
          channel,
          arena,
          changes,
          dimension === 'x' ? value.xCategories : value.yCategories,
          categoriesChanged
        );
        uploaded.set(id, buffer);
        return buffer;
      };
      this.bindings.set(layer, {
        x: upload('x'),
        y: upload('y'),
        extra: ['x2', 'y2', 'open', 'close'].map(name => {
          const channel =
            value.extra?.[name] ??
            (name === 'y2' ? value.extra?.low : undefined);
          if (channel === undefined) return upload(name === 'x2' ? 'x' : 'y');
          const id = channel.type === 'cat' ? `${layer}/${name}` : channel.slot;
          const cached = uploaded.get(id);
          if (cached !== undefined) return cached;
          const buffer = this.columns.sync(
            id,
            channel,
            arena,
            changes,
            name === 'x2' ? value.xCategories : value.yCategories,
            categoriesChanged
          );
          uploaded.set(id, buffer);
          return buffer;
        }),
        coordinates: value,
      });
    }
    if (resized) {
      for (const group of this.groups.values()) {
        group.binding = undefined;
      }
    }
    for (const description of groups) {
      const previous = this.groups.get(description.id);
      if (
        previous !== undefined &&
        previous.description.slots === description.slots
      ) {
        previous.description = description;
        continue;
      }
      const count = description.point
        ? description.slots.length
        : description.slots.length - 1;
      if (count <= 0) {
        previous?.geometry.dispose();
        previous?.uniform.destroy();
        this.groups.delete(description.id);
        continue;
      }
      const group = previous ?? {
        description,
        geometry: new GroupGeometry(this.device, description.point),
        uniform: this.device.createBuffer({
          label: `Sonar transform ${description.id}`,
          size: 304,
          usage: GPUBufferUsage.UNIFORM | GPUBufferUsage.COPY_DST,
        }),
        data: new ArrayBuffer(304),
        binding: undefined,
      };
      if (group.geometry.update(description.slots)) group.binding = undefined;
      group.description = description;
      this.groups.set(description.id, group);
    }
  }

  /** Submit one frame; navigation changes uniforms only, never mark payloads. */
  draw(
    width: number,
    height: number,
    layers: readonly LayerFrame[],
    theme: SonarTheme,
    pixelRatio: number
  ): void {
    if (this.disposed) {
      throw new Error('RENDERER_CLOSED: GPU resources released');
    }
    if (width <= 0 || height <= 0) return;
    const encoder = this.device.createCommandEncoder({ label: 'Sonar frame' });
    this.timedFrame = this.timer !== undefined;
    const pass = encoder.beginRenderPass({
      timestampWrites: this.timer?.writes(),
      colorAttachments: [
        {
          view: this.context.getCurrentTexture().createView(),
          loadOp: 'clear',
          storeOp: 'store',
          clearValue: {
            r: theme.background[0],
            g: theme.background[1],
            b: theme.background[2],
            a: theme.background[3],
          },
        },
      ],
    });
    pass.setPipeline(this.pipeline);
    const groupsByLayer = new Map<number, GroupResources[]>();
    for (const group of this.groups.values()) {
      const peers = groupsByLayer.get(group.description.layer) ?? [];
      peers.push(group);
      groupsByLayer.set(group.description.layer, peers);
    }
    for (const layer of layers) {
      const { x, y, viewport } = layer;
      if (viewport.width <= 0 || viewport.height <= 0) continue;
      pass.setViewport(
        viewport.x,
        viewport.y,
        viewport.width,
        viewport.height,
        0,
        1
      );
      pass.setScissorRect(
        Math.floor(viewport.x),
        Math.floor(viewport.y),
        Math.min(width - Math.floor(viewport.x), Math.ceil(viewport.width)),
        Math.min(height - Math.floor(viewport.y), Math.ceil(viewport.height))
      );
      const bindings = getOrThrow(this.bindings, layer.layer);
      const peers = groupsByLayer.get(layer.layer) ?? [];
      let styleBuffer = bindings.y;
      const { style } = bindings.coordinates;
      const customSymbols =
        style !== undefined &&
        peers.some(group =>
          /^[Mm]/.test(
            String(
              style.group(
                'symbol',
                group.description.group ?? BigInt(0),
                group.description.slots[0] ?? 0
              )
            )
          )
        );
      let resource = this.styles.get(layer.layer);
      if (style !== undefined && (style.hasRows || customSymbols)) {
        resource ??= new GpuStyles(this.device);
        this.styles.set(layer.layer, resource);
        styleBuffer = resource.sync(
          style,
          theme,
          peers.map(group => group.description)
        );
      }
      for (const [groupIndex, group] of peers.entries()) {
        // Optional style storage can grow independently of coordinate buffers.
        if (group.binding === undefined || group.styleBuffer !== styleBuffer) {
          assertNotNull(group.geometry.buffer, 'GEOMETRY_NOT_ALLOCATED');
          group.binding = this.device.createBindGroup({
            layout: this.pipeline.getBindGroupLayout(0),
            entries: [
              { binding: 0, resource: { buffer: bindings.x } },
              { binding: 1, resource: { buffer: bindings.y } },
              { binding: 2, resource: { buffer: group.geometry.buffer } },
              { binding: 3, resource: { buffer: group.uniform } },
              ...bindings.extra.map((buffer, i) => ({
                binding: i + 4,
                resource: { buffer },
              })),
              { binding: 8, resource: { buffer: styleBuffer } },
            ],
          });
          group.styleBuffer = styleBuffer;
        }
        const { data } = group;
        const floats = new Float32Array(data);
        const integers = new Uint32Array(data);
        writeAxis(floats, integers, 0, x);
        writeAxis(floats, integers, 8, y);
        floats.set(
          [
            viewport.width,
            viewport.height,
            theme.lineWidth * pixelRatio,
            theme.pointRadius * pixelRatio,
          ],
          16
        );
        writeStyleUniforms(
          floats,
          integers,
          group.description,
          bindings.coordinates,
          theme,
          pixelRatio,
          resource
        );
        integers[24] = bindings.coordinates.x.type === 'i64' ? 1 : 0;
        integers[25] = bindings.coordinates.y.type === 'i64' ? 1 : 0;
        integers[26] = markKind(
          group.description.mark,
          group.description.point
        );
        integers[27] = ['linear', 'hv', 'vh', 'hvh', 'spline'].indexOf(
          group.description.shape ?? 'linear'
        );
        const grouped =
          group.description.mark === 'bar' &&
          group.description.mode === 'group';
        floats.set(
          [
            bindings.coordinates.cellWidth ?? 1,
            bindings.coordinates.cellHeight ?? 1,
            grouped ? peers.length : 1,
            grouped ? groupIndex : 0,
          ],
          28
        );
        const { extra } = bindings.coordinates;
        integers.set(
          [
            extra?.x2?.type === 'i64' ? 1 : 0,
            (extra?.y2 ?? extra?.low)?.type === 'i64' ? 1 : 0,
            extra?.x2 === undefined ? 0 : 1,
            extra?.y2 === undefined && extra?.low === undefined ? 0 : 1,
          ],
          32
        );
        integers[36] = bindings.coordinates.horizontal === true ? 1 : 0;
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
        this.device.queue.writeBuffer(group.uniform, 0, data);
        pass.setBindGroup(0, group.binding);
        group.geometry.draw(pass, integers[37]);
      }
    }
    pass.end();
    this.timer?.resolve(encoder);
    this.device.queue.submit([encoder.finish()]);
  }

  /** Release this figure without destroying a device still used by other charts. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.groups.forEach(group => {
      group.geometry.dispose();
      group.uniform.destroy();
    });
    this.groups.clear();
    this.columns.dispose();
    this.bindings.clear();
    this.styles.forEach(style => style.dispose());
    this.styles.clear();
    this.timer?.dispose();
    this.context.unconfigure();
  }

  /** Backpressure the browser scheduler against completed GPU work, not submissions. */
  completed(): Promise<void> {
    return this.timedFrame && this.timer !== undefined
      ? this.timer.completed()
      : this.device.queue.onSubmittedWorkDone();
  }

  /** Enable timestamp allocation only while the opt-in profiler is active. */
  profile(monitor: PerformanceMonitor): void {
    if (monitor.enabled && this.device.features.has('timestamp-query')) {
      this.timer ??= new FrameTimer(this.device, monitor);
    } else {
      this.timer?.dispose();
      this.timer = undefined;
    }
  }

  /** Report live buffer ownership; swapchain/driver allocations are not observable. */
  get bytes(): number {
    let { bytes } = this.columns;
    for (const group of this.groups.values()) {
      bytes += group.geometry.capacity * 8 + 304;
    }
    for (const style of this.styles.values()) bytes += style.bytes;
    return bytes + (this.timer?.bytes ?? 0);
  }
}
