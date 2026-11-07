const devices = new WeakMap<GPU, Promise<GPUDevice>>();

/** Share one device request per GPU realm; clear failed/lost requests for recovery. */
export function getSharedDevice(gpu?: GPU): Promise<GPUDevice> {
  if (gpu === undefined) {
    return Promise.reject(
      new Error('WEBGPU_UNAVAILABLE: this browser does not expose WebGPU')
    );
  }
  const cached = devices.get(gpu);
  if (cached !== undefined) return cached;
  /** Request a supported adapter without forcing an unnecessary discrete GPU. */
  const request = async (): Promise<GPUDevice> => {
    const adapter = await gpu.requestAdapter({
      powerPreference: 'high-performance',
    });
    if (adapter === null) {
      throw new Error('WEBGPU_UNAVAILABLE: no compatible GPU adapter');
    }
    const device = await adapter.requestDevice({
      requiredFeatures: adapter.features.has('timestamp-query')
        ? ['timestamp-query']
        : [],
    });
    device.lost.then(() => {
      if (devices.get(gpu) === pending) devices.delete(gpu);
    });
    return device;
  };
  const pending = request().catch(error => {
    devices.delete(gpu);
    throw error instanceof Error ? error : new Error(String(error));
  });
  devices.set(gpu, pending);
  return pending;
}
