import type { dh } from '@deephaven/jsapi-types';
import type { DeltaSource } from '../transport/DeltaSource';
import type { TableHandle, WidgetHandle } from '../transport/jsapi/JsApiEvents';
import { isTable } from '../transport/jsapi/JsApiEvents';

/** One server-validated layer choice; coordinates are internal, exact scalar strings. */
export interface LodChoice {
  readonly layer: number;
  readonly level: number;
  readonly range?: readonly [string, string];
  readonly follow?: boolean;
}

/** Coalesce navigation; own at most one replacement and retire stale table handles. */
export class LodRequests {
  private latest?: { signature: string; layers: readonly LodChoice[] };

  private installed = '';

  /** Whether a viewport-sized replacement has completed its first snapshot. */
  get ready(): boolean {
    return this.installed !== '';
  }

  private requested = '';

  private navigating = false;

  private navigation = 0;

  private sentNavigation = 0;

  private response?: Pick<dh.WidgetMessageDetails, 'exportedObjects'>;

  private fetched?: TableHandle;

  private replacement?: AbortController;

  private request = 0;

  private pending = false;

  private installing = false;

  private closed = false;

  /** Requests up to this id belong to replaced tables; their replies are dropped. */
  private discardUpTo = 0;

  /** Bumped by `reset` so in-flight installs for replaced tables retire themselves. */
  private generation = 0;

  /** True between `reset` and `resume`, while new figure tables are installing. */
  private suspended = false;

  private timer?: ReturnType<typeof setTimeout>;

  private timeout?: ReturnType<typeof setTimeout>;

  private table?: TableHandle;

  private loading = false;

  private readonly listeners = new Set<(loading: boolean) => void>();

  /** Keep lifecycle and error reporting with the parent model, not the chart. */
  constructor(
    private readonly widget: WidgetHandle,
    private readonly source: (table: TableHandle) => DeltaSource,
    private readonly replace: (
      source: DeltaSource,
      signal: AbortSignal
    ) => Promise<void>,
    private readonly fail: (error: Error) => void
  ) {}

  /** Observe replacement work without invalidating renderer data on status-only changes. */
  subscribe(listener: (loading: boolean) => void): () => void {
    this.listeners.add(listener);
    listener(this.loading);
    return () => this.listeners.delete(listener);
  }

  /** Publish only loading transitions; navigation continues using the current marks. */
  private setLoading(loading: boolean): void {
    if (this.loading === loading) return;
    this.loading = loading;
    this.listeners.forEach(listener => listener(loading));
  }

  /** Hold replies and requests during input; install only the final settled view. */
  setNavigating(active: boolean): void {
    if (this.closed || active === this.navigating) return;
    this.navigating = active;
    if (active) {
      this.navigation += 1;
      clearTimeout(this.timer);
      this.timer = undefined;
      this.replacement?.abort();
    } else {
      this.consume();
      if (this.latest !== undefined) this.update(this.latest.layers);
    }
  }

  /** Queue the newest view without sending a control message for every input frame. */
  update(layers: readonly LodChoice[]): void {
    const signature = JSON.stringify(layers);
    this.latest = { signature, layers };
    if (
      this.closed ||
      this.suspended ||
      this.navigating ||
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
    if (
      this.closed ||
      this.suspended ||
      this.pending ||
      this.latest === undefined
    ) {
      return;
    }
    if (this.latest.signature === this.installed) {
      this.setLoading(false);
      return;
    }
    if (this.widget.sendMessage === undefined) {
      this.fail(new Error('LOD_TRANSPORT_UNAVAILABLE'));
      return;
    }
    this.requested = this.latest.signature;
    this.sentNavigation = this.navigation;
    this.pending = true;
    this.setLoading(true);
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
    if (
      this.closed ||
      ('request' in value &&
        typeof value.request === 'number' &&
        value.request <= this.discardUpTo)
    ) {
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
    this.response = detail;
    this.consume();
    return true;
  }

  /** Retire an obsolete navigation reply before fetching or decoding its marks. */
  private consume(): void {
    if (this.navigating) return;
    if (this.fetched !== undefined) {
      const handle = this.fetched;
      this.fetched = undefined;
      this.installTable(handle).catch(reason =>
        this.fail(reason instanceof Error ? reason : new Error(String(reason)))
      );
      return;
    }
    if (this.response === undefined) return;
    const detail = this.response;
    this.response = undefined;
    if (
      this.sentNavigation !== this.navigation &&
      this.latest?.signature !== this.requested
    ) {
      detail.exportedObjects.forEach(reference => reference.close());
      this.finish(false);
      return;
    }
    this.install(detail).catch(reason =>
      this.fail(reason instanceof Error ? reason : new Error(String(reason)))
    );
  }

  /** Complete one request without mistaking discarded views for installed coverage. */
  private finish(installed: boolean): void {
    if (installed) this.installed = this.requested;
    this.pending = false;
    this.installing = false;
    clearTimeout(this.timeout);
    if (this.latest !== undefined && this.latest.signature !== this.installed) {
      this.update(this.latest.layers);
    } else this.setLoading(false);
  }

  /** Make the replacement snapshot atomic; existing marks remain visible while loading. */
  private async install(
    detail: Pick<dh.WidgetMessageDetails, 'exportedObjects'>
  ): Promise<void> {
    const { generation } = this;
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
    if (this.closed || generation !== this.generation) {
      handle.close();
      return;
    }
    if (this.navigating) {
      this.fetched = handle;
      return;
    }
    await this.installTable(handle);
  }

  /** Recheck asynchronous arrivals before subscribing an obsolete navigation snapshot. */
  private async installTable(handle: TableHandle): Promise<void> {
    if (
      this.sentNavigation !== this.navigation &&
      this.latest?.signature !== this.requested
    ) {
      handle.close();
      this.finish(false);
      return;
    }
    const { generation } = this;
    const replacement = new AbortController();
    this.replacement = replacement;
    try {
      await this.replace(this.source(handle), replacement.signal);
    } catch (reason) {
      handle.close();
      if (generation !== this.generation) return;
      if (replacement.signal.aborted) {
        this.finish(false);
        return;
      }
      throw reason;
    } finally {
      if (this.replacement === replacement) this.replacement = undefined;
    }
    if (this.closed || generation !== this.generation) {
      handle.close();
      return;
    }
    this.table?.close();
    this.table = handle;
    this.finish(true);
  }

  /**
   * Forget every request for the figure's previous tables before new ones install.
   *
   * Returns the current viewport marks handle, which the caller closes once the
   * replacement marks are subscribed. Requests stay suspended until `resume`.
   */
  reset(): TableHandle | undefined {
    this.generation += 1;
    this.suspended = true;
    this.discardUpTo = this.request;
    clearTimeout(this.timer);
    clearTimeout(this.timeout);
    this.timer = undefined;
    this.replacement?.abort();
    this.response?.exportedObjects.forEach(reference => reference.close());
    this.response = undefined;
    this.fetched?.close();
    this.fetched = undefined;
    this.pending = false;
    this.installing = false;
    this.installed = '';
    this.requested = '';
    const retired = this.table;
    this.table = undefined;
    this.setLoading(false);
    return retired;
  }

  /** Re-request the latest viewport against the newly installed tables. */
  resume(): void {
    this.suspended = false;
    if (this.latest !== undefined) this.update(this.latest.layers);
  }

  /** Stop timers and close only the current replacement handle, not shared figure tables. */
  close(): void {
    this.closed = true;
    clearTimeout(this.timer);
    clearTimeout(this.timeout);
    this.replacement?.abort();
    this.response?.exportedObjects.forEach(reference => reference.close());
    this.response = undefined;
    this.fetched?.close();
    this.fetched = undefined;
    this.table?.close();
    this.table = undefined;
    this.setLoading(false);
    this.listeners.clear();
  }
}
