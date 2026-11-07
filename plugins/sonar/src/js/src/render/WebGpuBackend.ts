import { assertNotNull, getOrThrow } from '@deephaven/utils';
import type { ArenaChanges, MarkArena } from '../model/MarkArena';
import type { AxisScale } from './AxisScale';
import type {
  Backend,
  Coordinates,
  DrawGroup,
  LayerFrame,
  SonarTheme,
} from './Backend';
import { GpuColumns } from './GpuColumns';
import { MARK_SHADER } from './shaders';
import { splitFloat, splitInteger } from './values';
import { GroupGeometry } from './GroupGeometry';
import { FrameTimer } from './FrameTimer';
import type { PerformanceMonitor } from '../model/PerformanceMonitor';

interface GroupResources {
  description: DrawGroup;
  readonly geometry: GroupGeometry;
  readonly uniform: GPUBuffer;
  readonly data: ArrayBuffer;
  binding?: GPUBindGroup;
}

const pipelines = new WeakMap<
  GPUDevice,
  Map<GPUTextureFormat, Promise<GPURenderPipeline>>
>();

/** Cache the device's compiled mark program across all figures on the page. */
function pipelineFor(
  device: GPUDevice,
  format: GPUTextureFormat
): Promise<GPURenderPipeline> {
  let formats = pipelines.get(device);
  if (formats === undefined) {
    formats = new Map();
    pipelines.set(device, formats);
  }
  const cached = formats.get(format);
  if (cached !== undefined) return cached;
  const module = device.createShaderModule({
    label: 'Sonar marks',
    code: MARK_SHADER,
  });
  /** Report actionable WGSL locations rather than an opaque invalid-pipeline error. */
  const compile = async (): Promise<GPURenderPipeline> => {
    const info = await module.getCompilationInfo();
    const errors = info.messages.filter(message => message.type === 'error');
    if (errors.length > 0) {
      throw new Error(
        `GPU_SHADER_ERROR: ${errors
          .map(
            message =>
              `${message.lineNum}:${message.linePos} ${message.message}`
          )
          .join('; ')}`
      );
    }
    return device.createRenderPipelineAsync({
      label: 'Sonar line and point quads',
      layout: 'auto',
      vertex: { module, entryPoint: 'vertex' },
      fragment: {
        module,
        entryPoint: 'fragment',
        targets: [
          {
            format,
            blend: {
              color: { srcFactor: 'one', dstFactor: 'one-minus-src-alpha' },
              alpha: { srcFactor: 'one', dstFactor: 'one-minus-src-alpha' },
            },
          },
        ],
      },
      primitive: { topology: 'triangle-strip' },
    });
  };
  const pending = compile();
  formats.set(format, pending);
  return pending;
}

/** Encode one axis at its WGSL struct offsets, without rounding exact integer origins. */
function writeAxis(
  floats: Float32Array,
  integers: Uint32Array,
  offset: number,
  axis: AxisScale
): void {
  const numeric = Number(axis.origin);
  const integer =
    typeof axis.origin === 'bigint' ? axis.origin : BigInt(Math.trunc(numeric));
  integers.set(splitInteger(integer), offset);
  floats.set(splitFloat(numeric), offset + 2);
  floats.set([axis.min, axis.max], offset + 4);
  integers.set([axis.type === 'log' ? 1 : 0], offset + 6);
  floats.set(
    [typeof axis.origin === 'bigint' ? 0 : numeric - Math.trunc(numeric)],
    offset + 7
  );
}

/** Persistent GPU buffers and vertex-pulled geometry; no DOM, CSS, or frame scheduler. */
export class WebGpuBackend implements Backend {
  private readonly columns: GpuColumns;

  private readonly groups = new Map<string, GroupResources>();

  private readonly bindings = new Map<
    number,
    { x: GPUBuffer; y: GPUBuffer; coordinates: Coordinates }
  >();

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
          size: 112,
          usage: GPUBufferUsage.UNIFORM | GPUBufferUsage.COPY_DST,
        }),
        data: new ArrayBuffer(112),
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
      for (const group of this.groups.values()) {
        if (group.description.layer !== layer.layer) continue;
        if (group.binding === undefined) {
          assertNotNull(group.geometry.buffer, 'GEOMETRY_NOT_ALLOCATED');
          group.binding = this.device.createBindGroup({
            layout: this.pipeline.getBindGroupLayout(0),
            entries: [
              { binding: 0, resource: { buffer: bindings.x } },
              { binding: 1, resource: { buffer: bindings.y } },
              { binding: 2, resource: { buffer: group.geometry.buffer } },
              { binding: 3, resource: { buffer: group.uniform } },
            ],
          });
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
        floats.set(
          theme.palette[group.description.palette % theme.palette.length],
          20
        );
        integers[24] = bindings.coordinates.x.type === 'i64' ? 1 : 0;
        integers[25] = bindings.coordinates.y.type === 'i64' ? 1 : 0;
        integers[26] = group.description.point ? 1 : 0;
        this.device.queue.writeBuffer(group.uniform, 0, data);
        pass.setBindGroup(0, group.binding);
        group.geometry.draw(pass);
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
      bytes += group.geometry.capacity * 8 + 112;
    }
    return bytes + (this.timer?.bytes ?? 0);
  }
}
