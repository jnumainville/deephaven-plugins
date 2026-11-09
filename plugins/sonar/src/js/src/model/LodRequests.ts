import type { dh } from '@deephaven/jsapi-types';
import type { DeltaSource } from '../transport/DeltaSource';
import type { TableHandle, WidgetHandle } from '../transport/jsapi/JsApiEvents';
import { isTable } from '../transport/jsapi/JsApiEvents';

/** One server-validated layer choice; coordinates are internal, exact scalar strings. */
export interface LodChoice {
  readonly layer: number;
  readonly level: number;
  readonly range?: readonly [string, string];
}

/** Coalesce navigation; own at most one replacement and retire stale table handles. */
export class LodRequests {
  private latest?: { signature: string; layers: readonly LodChoice[] };

  private installed = '';

  private request = 0;

  private pending = false;

  private installing = false;

  private closed = false;

  private timer?: ReturnType<typeof setTimeout>;

  private timeout?: ReturnType<typeof setTimeout>;

  private table?: TableHandle;

  /** Keep lifecycle and error reporting with the parent model, not the chart. */
  constructor(
    private readonly widget: WidgetHandle,
    private readonly source: (table: TableHandle) => DeltaSource,
    private readonly replace: (source: DeltaSource) => Promise<void>,
    private readonly fail: (error: Error) => void
  ) {}

  /** Queue the newest view without sending a control message for every input frame. */
  update(layers: readonly LodChoice[]): void {
    const signature = JSON.stringify(layers);
    this.latest = { signature, layers };
    if (
      this.closed ||
      this.pending ||
      this.timer !== undefined ||
      signature === this.installed
    ) {
      return;
    }
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.send();
    }, 100);
  }

  /** Send only one compound view and wait for its first marks snapshot before another. */
  private send(): void {
    if (this.closed || this.pending || this.latest === undefined) return;
    if (this.widget.sendMessage === undefined) {
      this.fail(new Error('LOD_TRANSPORT_UNAVAILABLE'));
      return;
    }
    this.installed = this.latest.signature;
    this.pending = true;
    this.request += 1;
    this.timeout = setTimeout(
      () => this.fail(new Error('LOD_VIEW_TIMEOUT')),
      120000
    );
    try {
      this.widget.sendMessage(
        JSON.stringify({
          type: 'LOD_VIEW',
          request: this.request,
          layers: this.latest.layers,
        })
      );
    } catch (reason) {
      this.fail(reason instanceof Error ? reason : new Error(String(reason)));
    }
  }

  /** Accept only this connection's outstanding response and release unconsumed exports. */
  receive(
    value: unknown,
    detail: Pick<dh.WidgetMessageDetails, 'exportedObjects'>
  ): boolean {
    if (
      value === null ||
      typeof value !== 'object' ||
      !('type' in value) ||
      !['LOD_MARKS', 'LOD_ERROR'].includes(String(value.type))
    ) {
      return false;
    }
    if (this.closed) {
      detail.exportedObjects.forEach(reference => reference.close());
      return true;
    }
    if (
      !this.pending ||
      this.installing ||
      !('request' in value) ||
      value.request !== this.request
    ) {
      detail.exportedObjects.forEach(reference => reference.close());
      throw new Error('INVALID_LOD_RESPONSE: unexpected request');
    }
    if (value.type === 'LOD_ERROR') {
      detail.exportedObjects.forEach(reference => reference.close());
      throw new Error(
        'message' in value ? String(value.message) : 'LOD_VIEW_FAILED'
      );
    }
    if (
      detail.exportedObjects.length !== 1 ||
      detail.exportedObjects[0].type !== 'Table'
    ) {
      detail.exportedObjects.forEach(reference => reference.close());
      throw new Error('INVALID_LOD_RESPONSE: expected one marks table');
    }
    this.installing = true;
    this.install(detail).catch(reason =>
      this.fail(reason instanceof Error ? reason : new Error(String(reason)))
    );
    return true;
  }

  /** Make the replacement snapshot atomic; existing marks remain visible while loading. */
  private async install(
    detail: Pick<dh.WidgetMessageDetails, 'exportedObjects'>
  ): Promise<void> {
    const table: unknown = await detail.exportedObjects[0].fetch();
    if (!isTable(table)) {
      if (
        table !== null &&
        typeof table === 'object' &&
        'close' in table &&
        typeof table.close === 'function'
      ) {
        table.close();
      }
      throw new Error('INVALID_LOD_RESPONSE: expected native table');
    }
    const handle = table;
    if (this.closed) {
      handle.close();
      return;
    }
    try {
      await this.replace(this.source(handle));
    } catch (reason) {
      handle.close();
      throw reason;
    }
    if (this.closed) {
      handle.close();
      return;
    }
    this.table?.close();
    this.table = handle;
    this.pending = false;
    this.installing = false;
    clearTimeout(this.timeout);
    if (this.latest !== undefined) this.update(this.latest.layers);
  }

  /** Stop timers and close only the current replacement handle, not shared figure tables. */
  close(): void {
    this.closed = true;
    clearTimeout(this.timer);
    clearTimeout(this.timeout);
    this.table?.close();
    this.table = undefined;
  }
}
