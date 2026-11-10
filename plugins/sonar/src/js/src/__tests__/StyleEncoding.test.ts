/** @jest-environment node */
import { MarkArena } from '../model/MarkArena';
import { KeyIndex } from '../model/KeyIndex';
import { StyleEncoding } from '../render/StyleEncoding';
import { GpuStyles } from '../render/GpuStyles';
import { paletteIndex } from '../render/StyleScales';
import { writeStyleUniforms } from '../render/StyleUniforms';
import type { SonarTheme } from '../render/Backend';
import type { Layer } from '../spec/sonar-spec';
import { marks, keys, spec, delta } from './fixtures';

const theme: SonarTheme = {
  background: [1, 1, 1, 1],
  foreground: 'black',
  grid: 'gray',
  palette: [
    [1, 0, 0, 1],
    [0, 0, 1, 1],
  ],
  font: '12px sans-serif',
  lineWidth: 2,
  pointRadius: 3,
};

/** Reuse the production spec while treating y as an independent color channel. */
function styled() {
  const original = spec().layers[0];
  const layer: Layer = {
    ...original,
    channels: {
      ...original.channels,
      color: original.channels.y,
    },
    options: { color_scale: ['red', 'blue'] },
  };
  const arena = new MarkArena({ ...spec(), layers: [layer] });
  const dictionary = new KeyIndex();
  const encoding = new StyleEncoding(layer, arena, dictionary);
  arena.apply({
    type: 'snapshot',
    rows: marks([
      { id: BigInt(1), y: 1 },
      { id: BigInt(2), y: 2 },
    ]),
  });
  encoding.update(arena.takeChanges());
  return { layer, arena, dictionary, encoding };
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

it('keeps domain-only updates in uniforms, uploads only changed styles, and disposes resources', () => {
  const { encoding, arena } = styled();
  const destroy = jest.fn();
  const writeBuffer = jest.fn();
  const createBuffer = jest.fn(
    () => ({ destroy }) as Partial<GPUBuffer> as GPUBuffer
  );
  const device: Partial<GPUDevice> = {
    createBuffer,
    queue: { writeBuffer } as Partial<GPUQueue> as GPUQueue,
    limits: {
      maxBufferSize: 1_000_000,
      maxStorageBufferBindingSize: 1_000_000,
    } as GPUSupportedLimits,
  };
  const gpu = new GpuStyles(device as GPUDevice);
  gpu.sync(encoding, theme, []);
  expect(createBuffer).toHaveBeenCalledTimes(1);
  writeBuffer.mockClear();
  gpu.sync(encoding, theme, []);
  expect(writeBuffer).not.toHaveBeenCalled();
  arena.apply(delta(marks([]), marks([{ id: BigInt(2), key: 1, y: 20 }])));
  encoding.update(arena.takeChanges());
  expect(encoding.domains.get('color')).toEqual([1, 20]);
  gpu.sync(encoding, theme, []);
  expect(writeBuffer).toHaveBeenCalledTimes(1);
  expect(writeBuffer.mock.calls[0][1]).toBe(32);
  expect(writeBuffer.mock.calls[0][2].byteLength).toBe(32);
  gpu.dispose();
  gpu.dispose();
  expect(destroy).toHaveBeenCalledTimes(1);
});

it('keys-only group recoloring overrides rows without coordinate or style repacking', () => {
  const { encoding, arena, dictionary, layer } = styled();
  const rows = keys([{ id: BigInt(7), label: 'A' }]);
  const columns = new Map(rows.columns);
  columns.set('Style_color', ['blue']);
  dictionary.apply({ type: 'snapshot', rows: { ...rows, columns } });
  encoding.update(arena.takeChanges());
  expect(encoding.ranges).toEqual([]);
  expect(encoding.group('color', BigInt(7), 0)).toBe('blue');
  const data = new ArrayBuffer(304);
  const floats = new Float32Array(data);
  const integers = new Uint32Array(data);
  writeStyleUniforms(
    floats,
    integers,
    {
      id: '0/0/7',
      layer: 0,
      group: BigInt(7),
      palette: 0,
      point: true,
      slots: [0, 1],
    },
    {
      x: layer.channels.x,
      y: layer.channels.y,
      xCategories: new Map(),
      yCategories: new Map(),
      style: encoding,
    },
    theme,
    1
  );
  expect([...floats.slice(20, 24)]).toEqual([0, 0, 1, 1]);
  expect(integers[75] & 1).toBe(1);
  expect(encoding.color(0, BigInt(7), theme)).toEqual([0, 0, 1, 1]);
});

it('resolves hovered row colors at ramp endpoints, intermediate stops and constant domains', () => {
  const { encoding } = styled();
  const id = BigInt(7);
  expect(encoding.color(0, id, theme)).toEqual([1, 0, 0, 1]);
  expect(encoding.color(1, id, theme)).toEqual([0, 0, 1, 1]);
  encoding.domains.set('color', [0, 2]);
  expect(encoding.color(0, id, theme)).toEqual([0.5, 0, 0.5, 1]);
  encoding.domains.set('color', [1, 1]);
  expect(encoding.color(0, id, theme)).toEqual([0.5, 0, 0.5, 1]);
});

it('stores area gradient stops without allocating per-row GPU styles', () => {
  const { layer, arena, dictionary } = styled();
  const encoding = new StyleEncoding(
    {
      ...layer,
      mark: 'area',
      channels: { x: layer.channels.x, y: layer.channels.y },
      options: { fill_gradient: ['#ff000000', 'blue', 'red'] },
    },
    arena,
    dictionary
  );
  expect(encoding.hasRows).toBe(false);
  const writeBuffer = jest.fn();
  const device: Partial<GPUDevice> = {
    createBuffer: jest.fn(
      () => ({ destroy: jest.fn() }) as Partial<GPUBuffer> as GPUBuffer
    ),
    queue: { writeBuffer } as Partial<GPUQueue> as GPUQueue,
    limits: {
      maxBufferSize: 1_000_000,
      maxStorageBufferBindingSize: 1_000_000,
    } as GPUSupportedLimits,
  };
  const gpu = new GpuStyles(device as GPUDevice);
  gpu.sync(encoding, theme, []);
  expect(gpu.rampOffset).toBe(0);
  expect(gpu.textOffset - gpu.gradientOffset).toBe(3);
  expect(gpu.bytes).toBe((encoding.stops().length + 3) * 32);
  const gradient = writeBuffer.mock.calls.find(
    call => call[1] === gpu.gradientOffset * 32
  );
  expect([...gradient![2]]).toEqual([
    1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0,
  ]);
  writeBuffer.mockClear();
  gpu.sync(encoding, theme, []);
  expect(writeBuffer).not.toHaveBeenCalled();
  gpu.dispose();
});

it('uses assigned consecutive palette slots rather than hash modulo for group uniforms', () => {
  const id = BigInt('-3918773123135741');
  const first = new KeyIndex();
  const second = new KeyIndex();
  first.apply({ type: 'snapshot', rows: keys([{ id }, { id: BigInt(3) }]) });
  second.apply({ type: 'snapshot', rows: keys([{ id: BigInt(3) }, { id }]) });
  expect(first.paletteSlot(id)).not.toBe(second.paletteSlot(id));
  expect(paletteIndex(id, theme.palette.length)).toBe(0);
  const { layer } = styled();
  const buffers = [first, second].map((dictionary, index) => {
    const data = new ArrayBuffer(304);
    writeStyleUniforms(
      new Float32Array(data),
      new Uint32Array(data),
      {
        id: String(index),
        layer: index,
        group: id,
        grouped: true,
        palette: dictionary.paletteSlot(id) ?? 0,
        point: false,
        slots: [0],
      },
      {
        x: layer.channels.x,
        y: layer.channels.y,
        xCategories: new Map(),
        yCategories: new Map(),
      },
      theme,
      1
    );
    return new Float32Array(data).slice(20, 24);
  });
  expect([...buffers[0]]).toEqual([1, 0, 0, 1]);
  expect([...buffers[1]]).toEqual([0, 0, 1, 1]);
});

it('keeps literal group styles out of row storage and rejects invalid mapped outputs', () => {
  const { layer, arena, dictionary } = styled();
  const literal = new StyleEncoding(
    {
      ...layer,
      channels: { x: layer.channels.x, y: layer.channels.y },
      options: { color: 'blue', size: 0, opacity: 0 },
    },
    arena,
    dictionary
  );
  expect(literal.hasRows).toBe(false);
  expect(literal.group('size', BigInt(7), 0)).toBe(0);
  expect(literal.group('opacity', BigInt(7), 0)).toBe(0);
  const invalid = new StyleEncoding(
    {
      ...layer,
      channels: { ...layer.channels, opacity: layer.channels.y },
      options: { opacity_map: { '1': 2 } },
    },
    arena,
    dictionary
  );
  invalid.update(arena.takeChanges());
  expect(() => invalid.row(0, theme)).toThrow('INVALID_STYLE');
});

it('does not upload dirty row ranges after selection-only storage is released', () => {
  const { layer, arena, dictionary } = styled();
  const encoding = new StyleEncoding(
    {
      ...layer,
      channels: { x: layer.channels.x, y: layer.channels.y },
      options: {},
    },
    arena,
    dictionary
  );
  encoding.update(arena.takeChanges());
  const writeBuffer = jest.fn();
  const createBuffer = jest.fn(
    () => ({ destroy: jest.fn() }) as Partial<GPUBuffer> as GPUBuffer
  );
  const device: Partial<GPUDevice> = {
    createBuffer,
    queue: { writeBuffer } as Partial<GPUQueue> as GPUQueue,
    limits: {
      maxBufferSize: 1_000_000,
      maxStorageBufferBindingSize: 1_000_000,
    } as GPUSupportedLimits,
  };
  const gpu = new GpuStyles(device as GPUDevice);
  gpu.sync(encoding, theme, [], new Set([0]));
  expect(gpu.rampOffset).toBeGreaterThan(0);
  gpu.sync(encoding, theme, []);
  expect(gpu.rampOffset).toBe(0);
  writeBuffer.mockClear();
  arena.apply(delta(marks([{ id: BigInt(3), key: 2, y: 3 }]), marks([])));
  encoding.update(arena.takeChanges());
  expect(encoding.ranges.length).toBeGreaterThan(0);
  gpu.sync(encoding, theme, []);
  expect(writeBuffer).not.toHaveBeenCalled();
  gpu.sync(encoding, theme, [], new Set([2]));
  expect(gpu.rampOffset).toBeGreaterThan(0);
  expect(writeBuffer).toHaveBeenCalled();
  gpu.dispose();
});
