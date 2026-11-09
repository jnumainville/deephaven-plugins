import { MARK_SHADER } from './shaders';
import type { GroupGeometry } from './GroupGeometry';
import type { Viewport } from './Backend';

export interface PickDraw {
  readonly binding: GPUBindGroup;
  readonly geometry: GroupGeometry;
  readonly primitives: number;
  readonly viewport: Viewport;
  readonly clips?: readonly Viewport[];
}

/** On-demand integer raster picking shares the exact visible mark shader and buffers. */
export class GpuPick {
  private pipeline?: Promise<GPURenderPipeline>;

  private texture?: GPUTexture;

  private buffer?: GPUBuffer;

  private closed = false;

  private width = 0;

  private height = 0;

  private pending: Promise<void> = Promise.resolve();

  constructor(
    private readonly device: GPUDevice,
    private readonly layout: GPUBindGroupLayout
  ) {}

  /** Read one pixel, never the image; the caller discards stale pointer/data generations. */
  read(
    x: number,
    y: number,
    width: number,
    height: number,
    draws: () => readonly PickDraw[]
  ): Promise<number | undefined> {
    const result = this.pending.then(() =>
      this.readPixel(x, y, width, height, draws)
    );
    // The request retains its rejection; the sequencing tail must allow later requests to run.
    this.pending = result.then(
      () => undefined,
      () => undefined
    );
    return result;
  }

  private async readPixel(
    x: number,
    y: number,
    width: number,
    height: number,
    draws: () => readonly PickDraw[]
  ): Promise<number | undefined> {
    if (this.closed) return undefined;
    this.pipeline ??= this.device.createRenderPipelineAsync({
      label: 'Sonar pick',
      layout: this.device.createPipelineLayout({
        bindGroupLayouts: [this.layout],
      }),
      vertex: { module: this.module(), entryPoint: 'vertex' },
      fragment: {
        module: this.module(),
        entryPoint: 'pickFragment',
        targets: [{ format: 'r32uint' }],
      },
      primitive: { topology: 'triangle-strip' },
    });
    const pipeline = await this.pipeline;
    if (this.closed) return undefined;
    if (this.width !== width || this.height !== height) {
      this.texture?.destroy();
      this.texture = this.device.createTexture({
        label: 'Sonar pick IDs',
        size: [width, height],
        format: 'r32uint',
        usage: GPUTextureUsage.RENDER_ATTACHMENT | GPUTextureUsage.COPY_SRC,
      });
      this.width = width;
      this.height = height;
    }
    this.buffer ??= this.device.createBuffer({
      label: 'Sonar pick pixel',
      size: 256,
      usage: GPUBufferUsage.COPY_DST | GPUBufferUsage.MAP_READ,
    });
    const { texture } = this;
    if (texture === undefined) throw new Error('PICK_TEXTURE_NOT_READY');
    const encoder = this.device.createCommandEncoder({ label: 'Sonar pick' });
    const pass = encoder.beginRenderPass({
      colorAttachments: [
        {
          view: texture.createView(),
          loadOp: 'clear',
          storeOp: 'store',
          clearValue: { r: 0, g: 0, b: 0, a: 0 },
        },
      ],
    });
    pass.setPipeline(pipeline);
    // Clip raster work to the pointer pixel, while retaining the full coordinate transform.
    pass.setScissorRect(Math.floor(x), Math.floor(y), 1, 1);
    for (const draw of draws()) {
      const v = draw.viewport;
      if (
        !(draw.clips ?? [v]).some(
          clip =>
            x >= clip.x &&
            y >= clip.y &&
            x < clip.x + clip.width &&
            y < clip.y + clip.height
        )
      ) {
        continue;
      }
      pass.setViewport(v.x, v.y, v.width, v.height, 0, 1);
      pass.setBindGroup(0, draw.binding);
      draw.geometry.draw(pass, draw.primitives);
    }
    pass.end();
    encoder.copyTextureToBuffer(
      { texture, origin: [Math.floor(x), Math.floor(y)] },
      { buffer: this.buffer, bytesPerRow: 256 },
      [1, 1]
    );
    this.device.queue.submit([encoder.finish()]);
    const { buffer } = this;
    await buffer.mapAsync(GPUMapMode.READ);
    const id = new Uint32Array(buffer.getMappedRange())[0];
    buffer.unmap();
    return this.closed || id === 0 ? undefined : id - 1;
  }

  private module(): GPUShaderModule {
    return this.device.createShaderModule({
      label: 'Sonar pick marks',
      code: MARK_SHADER,
    });
  }

  get bytes(): number {
    return this.width * this.height * 4 + (this.buffer === undefined ? 0 : 256);
  }

  dispose(): void {
    this.closed = true;
    this.texture?.destroy();
    this.buffer?.destroy();
  }
}
