import type { DrawGroup } from './Backend';
import type { GroupGeometry } from './GroupGeometry';

export interface GroupResources {
  description: DrawGroup;
  readonly geometry: GroupGeometry;
  readonly uniform: GPUBuffer;
  readonly data: ArrayBuffer;
  binding?: GPUBindGroup;
  styleBuffer?: GPUBuffer;
}
