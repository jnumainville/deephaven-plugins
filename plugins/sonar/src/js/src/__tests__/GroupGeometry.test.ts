/** @jest-environment node */
import { GroupGeometry } from '../render/GroupGeometry';

/** Emulate byte-addressed GPU writes so circular geometry is checked, not just call counts. */
function setup(point: boolean) {
  const contents = new Map<GPUBuffer, Uint8Array>();
  const createBuffer = jest.fn((descriptor: GPUBufferDescriptor) => {
    const partial: Partial<GPUBuffer> = { destroy: jest.fn() };
    const buffer = partial as GPUBuffer;
    contents.set(buffer, new Uint8Array(descriptor.size));
    return buffer;
  });
  const queue: Partial<GPUQueue> = {
    writeBuffer: jest.fn(
      (buffer: GPUBuffer, offset: number, data: AllowSharedBufferSource) => {
        const target = contents.get(buffer);
        if (target === undefined) throw new Error('Missing GPU buffer');
        const bytes = ArrayBuffer.isView(data)
          ? new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
          : new Uint8Array(data);
        target.set(bytes, offset);
        return undefined;
      }
    ),
  };
  const partial: Partial<GPUDevice> = {
    createBuffer,
    queue: queue as GPUQueue,
    limits: {
      maxBufferSize: 1e8,
      maxStorageBufferBindingSize: 1e8,
    } as GPUSupportedLimits,
  };
  const geometry = new GroupGeometry(partial as GPUDevice, point);
  /** Decode logical pairs in actual draw order, including a wrapped buffer. */
  const pairs = (): number[][] => {
    const bytes = geometry.buffer && contents.get(geometry.buffer);
    if (bytes === undefined) return [];
    const values = new Uint32Array(bytes.buffer);
    return Array.from({ length: geometry.count }, (_, i) => {
      const index = ((geometry.start + i) % geometry.capacity) * 2;
      return [values[index], values[index + 1]];
    });
  };
  return { geometry, createBuffer, pairs };
}

beforeAll(() => {
  Object.defineProperty(globalThis, 'GPUBufferUsage', {
    configurable: true,
    value: { STORAGE: 128, COPY_DST: 8 },
  });
});
afterAll(() => {
  Reflect.deleteProperty(globalThis, 'GPUBufferUsage');
});

it.each([false, true])(
  'retains rolling geometry and uploads only the new tail (points=%s)',
  point => {
    const { geometry, createBuffer, pairs } = setup(point);
    let slots = Array.from({ length: 10000 }, (_, i) => i);
    geometry.update(slots);
    const initialBytes = geometry.uploadedBytes;
    for (let tick = 0; tick < 30; tick += 1) {
      slots = [
        ...slots.slice(1000),
        ...Array.from({ length: 1000 }, (_, i) => 10000 + tick * 1000 + i),
      ];
      geometry.update(slots);
      const current = slots;
      expect(pairs()).toEqual(
        current
          .slice(0, point ? undefined : -1)
          .map((slot, i) => [slot, current[i + (point ? 0 : 1)]])
      );
    }
    expect(createBuffer).toHaveBeenCalledTimes(1);
    expect(geometry.uploadedBytes - initialBytes).toBe(30 * 1000 * 8);
  }
);

it('preserves arbitrary reorder, middle deletions, growth, shrink and single-point transitions', () => {
  const { geometry, pairs } = setup(false);
  for (const slots of [
    [1, 2, 3],
    [3, 1, 2],
    [3, 2],
    [5],
    [5, 6],
    Array.from({ length: 40 }, (_, i) => i),
    [],
    [8, 9],
  ]) {
    geometry.update(slots);
    expect(pairs()).toEqual(
      slots.slice(0, -1).map((slot, i) => [slot, slots[i + 1]])
    );
  }
});
