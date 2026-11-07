/** @jest-environment node */
import { GpuColumns } from '../render/GpuColumns';
import { MarkArena } from '../model/MarkArena';
import { delta, marks, spec } from './fixtures';

/** Provide spyable GPU allocation/upload boundaries, not a fake rasterizer. */
function gpu() {
  const buffers: { destroy: jest.Mock }[] = [];
  const createBuffer = jest.fn(() => {
    const buffer = { destroy: jest.fn() };
    buffers.push(buffer);
    return buffer as Partial<GPUBuffer> as GPUBuffer;
  });
  const writeBuffer = jest.fn();
  const queue: Partial<GPUQueue> = { writeBuffer };
  const device: Partial<GPUDevice> = {
    createBuffer,
    queue: queue as GPUQueue,
    limits: {
      maxStorageBufferBindingSize: 1024 * 1024,
      maxBufferSize: 1024 * 1024,
    } as GPUSupportedLimits,
  };
  return { device: device as GPUDevice, createBuffer, writeBuffer, buffers };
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

it('uploads only the modified numeric slot and refreshes buffers only on capacity growth', () => {
  const { device, writeBuffer, createBuffer, buffers } = gpu();
  const arena = new MarkArena(spec());
  const columns = new GpuColumns(device);
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id: BigInt(1) }, { id: BigInt(2) }]),
  });
  columns.resize(arena.active.length);
  columns.sync(
    'F0',
    spec().layers[0].channels.y,
    arena,
    arena.takeChanges(),
    new Map(),
    false
  );
  expect(createBuffer).toHaveBeenCalledTimes(1);
  writeBuffer.mockClear();
  arena.apply(delta(marks([]), marks([{ id: BigInt(2), key: 1, y: 7 }])));
  columns.sync(
    'F0',
    spec().layers[0].channels.y,
    arena,
    arena.takeChanges(),
    new Map(),
    false
  );
  expect(writeBuffer).toHaveBeenCalledTimes(1);
  expect(writeBuffer.mock.calls[0][1]).toBe(8);
  expect(writeBuffer.mock.calls[0][2].byteLength).toBe(8);
  expect([...new Float32Array(writeBuffer.mock.calls[0][2])]).toEqual([7, 0]);
  writeBuffer.mockClear();
  columns.sync(
    'F0',
    spec().layers[0].channels.y,
    arena,
    arena.takeChanges(),
    new Map(),
    false
  );
  expect(writeBuffer).not.toHaveBeenCalled();
  expect(columns.resize(arena.active.length)).toBe(false);
  columns.dispose();
  columns.dispose();
  expect(buffers[0].destroy).toHaveBeenCalledTimes(1);
});

it('restores both raw int64 words even when only the low word changes', () => {
  const { device, writeBuffer } = gpu();
  const arena = new MarkArena(spec());
  const columns = new GpuColumns(device);
  const x = BigInt('1794000000000000000');
  arena.apply({ type: 'snapshot', rows: marks([{ id: BigInt(1), x }]) });
  columns.resize(arena.active.length);
  columns.sync(
    'I0',
    spec().layers[0].channels.x,
    arena,
    arena.takeChanges(),
    new Map(),
    false
  );
  writeBuffer.mockClear();
  arena.apply(delta(marks([]), marks([{ id: BigInt(1), x: x + BigInt(1) }])));
  columns.sync(
    'I0',
    spec().layers[0].channels.x,
    arena,
    arena.takeChanges(),
    new Map(),
    false
  );
  const words = new Uint32Array(writeBuffer.mock.calls[0][2]);
  expect(words[0]).toBe(Number(BigInt.asUintN(32, x >> BigInt(32))));
  expect(words[1]).toBe(Number(BigInt.asUintN(32, x + BigInt(1))));
});

it('reports actual device resource limits rather than silently dropping a channel', () => {
  const { device } = gpu();
  const arena = new MarkArena(spec());
  const columns = new GpuColumns(device);
  columns.resize(1024 * 1024);
  expect(() =>
    columns.sync(
      'F0',
      spec().layers[0].channels.y,
      arena,
      arena.takeChanges(),
      new Map(),
      false
    )
  ).toThrow('VRAM_BUDGET');
});

it('coalesces overlapping high/low dirty ranges into one upload without expanding them to row ids', () => {
  const { device, writeBuffer } = gpu();
  const arena = new MarkArena(spec());
  const columns = new GpuColumns(device);
  arena.apply({
    type: 'snapshot',
    rows: marks([{ id: BigInt(1) }, { id: BigInt(2) }, { id: BigInt(3) }]),
  });
  columns.resize(arena.active.length);
  const channel = spec().layers[0].channels.x;
  const changes = arena.takeChanges();
  columns.sync('I0', channel, arena, changes, new Map(), false);
  writeBuffer.mockClear();
  columns.sync(
    'I0',
    channel,
    arena,
    {
      ...changes,
      columns: new Map([
        ['I0Hi', [{ start: 0, end: 2 }]],
        ['I0Lo', [{ start: 1, end: 3 }]],
      ]),
    },
    new Map(),
    false
  );
  expect(writeBuffer).toHaveBeenCalledTimes(1);
  expect(writeBuffer.mock.calls[0][1]).toBe(0);
  expect(writeBuffer.mock.calls[0][2].byteLength).toBe(24);
});
