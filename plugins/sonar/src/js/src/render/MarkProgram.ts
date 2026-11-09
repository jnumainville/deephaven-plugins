import type { AxisScale } from './AxisScale';
import { MARK_SHADER } from './shaders';
import { splitFloat, splitInteger } from './values';

const pipelines = new WeakMap<
  GPUDevice,
  Map<GPUTextureFormat, Promise<GPURenderPipeline>>
>();

/** Cache compiled programs across figures without allocating unused mark resources. */
export function pipelineFor(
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
  /** Preserve actionable compilation errors instead of drawing an empty frame. */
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
      label: 'Sonar Cartesian marks',
      layout: device.createPipelineLayout({
        bindGroupLayouts: [
          device.createBindGroupLayout({
            entries: Array.from({ length: 9 }, (_, binding) => ({
              binding,
              visibility:
                binding === 3 || binding === 8
                  ? GPUShaderStage.VERTEX | GPUShaderStage.FRAGMENT
                  : GPUShaderStage.VERTEX,
              buffer: { type: binding === 3 ? 'uniform' : 'read-only-storage' },
            })),
          }),
        ],
      }),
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

/** Encode axis origins without rounding exact integer coordinates through doubles. */
export function writeAxis(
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

/** Select a shader primitive without adding per-mark pipelines or subscriptions. */
export function markKind(mark: string | undefined, point: boolean): number {
  return (
    {
      bar: 2,
      histogram: 2,
      rect: 2,
      heatmap: 2,
      area: 3,
      candlestick: 4,
      ohlc: 5,
      rule: 6,
      band: 7,
      text: 8,
    }[mark ?? ''] ?? (point ? 1 : 0)
  );
}

/** Expand step/spline and financial marks into a bounded number of instances. */
export function primitiveCount(mark?: string, shape?: string): number {
  if (mark === 'ohlc') return 3;
  if (mark === 'candlestick') return 2;
  return { hv: 2, vh: 2, hvh: 3, spline: 16 }[shape ?? ''] ?? 1;
}
