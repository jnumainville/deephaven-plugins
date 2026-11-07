/** @jest-environment node */
import { getSharedDevice } from '../render/sharedDevice';

it('shares concurrent requests and never destroys a device when a consumer closes', async () => {
  const device = {
    lost: new Promise<GPUDeviceLostInfo>(() => {
      // This device deliberately stays live for the duration of the test.
    }),
    destroy: jest.fn(),
  } as Partial<GPUDevice> as GPUDevice;
  const requestDevice = jest.fn(async () => device);
  const adapter: Partial<GPUAdapter> = {
    requestDevice,
    features: new Set(['timestamp-query']) as GPUSupportedFeatures,
  };
  const gpu = {
    requestAdapter: jest.fn(async () => adapter as GPUAdapter),
  } as Partial<GPU> as GPU;
  const [first, second] = await Promise.all([
    getSharedDevice(gpu),
    getSharedDevice(gpu),
  ]);
  expect(first).toBe(second);
  expect(requestDevice).toHaveBeenCalledTimes(1);
  expect(requestDevice).toHaveBeenCalledWith({
    requiredFeatures: ['timestamp-query'],
  });
  expect(gpu.requestAdapter).toHaveBeenCalledTimes(1);
  expect(device.destroy).not.toHaveBeenCalled();
});

it('clears lost and rejected requests so charts can recover', async () => {
  let lose: ((info: GPUDeviceLostInfo) => void) | undefined;
  const lost = new Promise<GPUDeviceLostInfo>(resolve => {
    lose = resolve;
  });
  const device = { lost } as Partial<GPUDevice> as GPUDevice;
  const gpu = {
    requestAdapter: jest.fn(
      async () =>
        ({
          requestDevice: async () => device,
          features: new Set() as GPUSupportedFeatures,
        }) as GPUAdapter
    ),
  } as Partial<GPU> as GPU;
  await getSharedDevice(gpu);
  lose?.({ reason: 'unknown', message: 'test loss' } as GPUDeviceLostInfo);
  await Promise.resolve();
  await getSharedDevice(gpu);
  expect(gpu.requestAdapter).toHaveBeenCalledTimes(2);
  const unsupported = {
    requestAdapter: jest.fn(async () => null),
  } as Partial<GPU> as GPU;
  await expect(getSharedDevice(undefined)).rejects.toThrow(
    'WEBGPU_UNAVAILABLE'
  );
  await expect(getSharedDevice(unsupported)).rejects.toThrow(
    'WEBGPU_UNAVAILABLE'
  );
  await expect(getSharedDevice(unsupported)).rejects.toThrow(
    'WEBGPU_UNAVAILABLE'
  );
  expect(unsupported.requestAdapter).toHaveBeenCalledTimes(2);
});
