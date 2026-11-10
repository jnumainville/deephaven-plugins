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
import { pipelineFor } from './MarkProgram';
import { GroupGeometry } from './GroupGeometry';
import { FrameTimer } from './FrameTimer';
import type { PerformanceMonitor } from '../model/PerformanceMonitor';
import { GpuStyles } from './GpuStyles';
import { groupUniforms } from './GroupUniforms';
import type { GroupResources } from './GroupResources';
import { GpuPick, type PickDraw } from './GpuPick';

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

  private picker?: GpuPick;

  private frames: readonly LayerFrame[] = [];

  private size = [0, 0];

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
          size: 320,
          usage: GPUBufferUsage.UNIFORM | GPUBufferUsage.COPY_DST,
        }),
        data: new ArrayBuffer(320),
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
    this.size = [width, height];
    this.frames = layers;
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
      const { viewport } = layer;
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
      const peers = (groupsByLayer.get(layer.layer) ?? []).filter(
        group => layer.hidden?.has(group.description.id) !== true
      );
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
      if (
        style !== undefined &&
        (style.hasRows ||
          style.layer.options.fill_gradient !== undefined ||
          style.layer.mark === 'text' ||
          customSymbols ||
          layer.selected !== undefined ||
          resource !== undefined)
      ) {
        resource ??= new GpuStyles(this.device);
        this.styles.set(layer.layer, resource);
        styleBuffer = resource.sync(
          style,
          theme,
          peers.map(group => group.description),
          layer.selected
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
        const primitives = groupUniforms(
          group,
          bindings.coordinates,
          layer,
          theme,
          pixelRatio,
          resource,
          peers.length,
          groupIndex
        );
        this.device.queue.writeBuffer(group.uniform, 0, group.data);
        pass.setBindGroup(0, group.binding);
        if (layer.clips === undefined) {
          group.geometry.draw(pass, primitives);
        } else {
          for (const clip of layer.clips) {
            pass.setScissorRect(
              Math.floor(clip.x),
              Math.floor(clip.y),
              Math.min(width - Math.floor(clip.x), Math.ceil(clip.width)),
              Math.min(height - Math.floor(clip.y), Math.ceil(clip.height))
            );
            group.geometry.draw(pass, primitives);
          }
        }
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
    this.picker?.dispose();
    this.frames = [];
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

  /** Allocate no picking resources until an enabled interaction asks for a hit. */
  pick(x: number, y: number): Promise<number | undefined> {
    if (this.disposed) return Promise.reject(new Error('RENDERER_CLOSED'));
    this.picker ??= new GpuPick(
      this.device,
      this.pipeline.getBindGroupLayout(0)
    );
    return this.picker.read(x, y, this.size[0], this.size[1], () =>
      this.pickDraws()
    );
  }

  /** Report live buffer ownership; swapchain/driver allocations are not observable. */
  private pickDraws(): readonly PickDraw[] {
    const draws: PickDraw[] = [];
    for (const frame of this.frames) {
      for (const group of this.groups.values()) {
        if (
          group.description.layer === frame.layer &&
          group.binding !== undefined &&
          frame.hidden?.has(group.description.id) !== true
        ) {
          draws.push({
            binding: group.binding,
            geometry: group.geometry,
            primitives: new Uint32Array(group.data)[37],
            viewport: frame.viewport,
            clips: frame.clips,
          });
        }
      }
    }
    return draws;
  }

  get bytes(): number {
    let { bytes } = this.columns;
    for (const group of this.groups.values()) {
      bytes += group.geometry.capacity * 8 + 320;
    }
    for (const style of this.styles.values()) bytes += style.bytes;
    return bytes + (this.timer?.bytes ?? 0) + (this.picker?.bytes ?? 0);
  }
}
