import type { dh } from '@deephaven/jsapi-types';
import { assertNotNull } from '@deephaven/utils';
import type { Spec } from '../spec/sonar-spec';
import { validateSpec } from '../spec/validateSpec';
import type { DeltaSource, TableUpdate } from '../transport/DeltaSource';
import { JsApiDeltaSource } from '../transport/jsapi/JsApiDeltaSource';
import type {
  JsApiEvents,
  TableHandle,
  WidgetHandle,
} from '../transport/jsapi/JsApiEvents';
import { KeyIndex } from './KeyIndex';
import { MarkArena } from './MarkArena';
import { PerformanceMonitor } from './PerformanceMonitor';
import { EventRequests } from './EventRequests';
import { LodRequests, type LodChoice } from './LodRequests';
import { isTable } from '../transport/jsapi/JsApiEvents';
import { swapTables } from './TableSwap';
import {
  parseFilterState,
  parseViewAction,
  type FilterState,
  type ViewAction,
} from './ViewMessages';

type SourceFactory = (
  table: TableHandle,
  name: 'marks' | 'keys'
) => DeltaSource;

/** Observable loading/failure state; data itself stays in column-major model storage. */
export interface ModelState {
  readonly status: 'loading' | 'ready' | 'error' | 'closed';
  readonly rows: number;
  readonly keys: number;
  readonly error?: Error;
}

/** The validated initial FIGURE message. */
interface Envelope {
  readonly spec: Spec;
  readonly marks: number;
  readonly keys: number;
  readonly filters: FilterState;
  /** Whether the server object is a Python view controller. */
  readonly view: boolean;
}

/** Read the initial figure envelope without trusting arbitrary JSON or export indexes. */
function envelope(value: unknown): Envelope {
  if (
    typeof value !== 'object' ||
    value === null ||
    !('type' in value) ||
    value.type !== 'FIGURE' ||
    !('spec' in value) ||
    !('tables' in value) ||
    typeof value.tables !== 'object' ||
    value.tables === null ||
    !('marks' in value.tables) ||
    !('keys' in value.tables)
  ) {
    throw new Error(
      'INVALID_MESSAGE: expected a FIGURE with marks and keys references'
    );
  }
  const { marks, keys } = value.tables;
  if (
    !Number.isInteger(marks) ||
    !Number.isInteger(keys) ||
    typeof marks !== 'number' ||
    typeof keys !== 'number' ||
    marks < 0 ||
    keys < 0 ||
    marks === keys
  ) {
    throw new Error('INVALID_MESSAGE: invalid table reference indexes');
  }
  const message = value as Record<string, unknown>;
  return {
    spec: validateSpec(value.spec),
    marks,
    keys,
    filters: parseFilterState(message),
    view: message.view === true,
  };
}

/** Own exactly two active data sources and one widget stream, with no DOM dependency. */
export class SonarModel {
  spec?: Spec;

  arena?: MarkArena;

  readonly keys = new KeyIndex();

  readonly performance = new PerformanceMonitor();

  private readonly listeners = new Set<(state: ModelState) => void>();

  private readonly tables = new Set<TableHandle>();

  private readonly sources = new Map<'marks' | 'keys', DeltaSource>();

  private readonly cleanup: (() => void)[] = [];

  private readonly loaded = new Set<string>();

  private pending?: { source: DeltaSource; reject: (error: Error) => void };

  private state: ModelState = { status: 'loading', rows: 0, keys: 0 };

  private started = false;

  private disposed = false;

  private readonly makeSource: SourceFactory;

  readonly events: EventRequests;

  private readonly lod: LodRequests;

  /** Filter columns, missing required values and the last filter error. */
  filters: FilterState = { columns: [], missing: [] };

  /** Whether a Python view controller drives this figure (enables VIEW_CHANGE reports). */
  controlled = false;

  private readonly filterListeners = new Set<(state: FilterState) => void>();

  private sentFilters = '{}';

  private readonly viewActions: ViewAction[] = [];

  private viewListener?: (action: ViewAction) => void;

  private tableSwap?: AbortController;

  /** Viewport marks handles still feeding the old marks source during a swap. */
  private readonly retired: TableHandle[] = [];

  /** Observe filter metadata and gating; called immediately with the current state. */
  subscribeFilters(listener: (state: FilterState) => void): () => void {
    this.filterListeners.add(listener);
    listener(this.filters);
    return () => this.filterListeners.delete(listener);
  }

  /** Send the complete client filter values; repeated identical sets are not resent. */
  setFilters(values: Readonly<Record<string, string | null>>): void {
    const message = JSON.stringify(values, Object.keys(values).sort());
    if (this.disposed || message === this.sentFilters) return;
    this.sentFilters = message;
    this.widget.sendMessage?.(
      JSON.stringify({ type: 'FILTER', filters: values })
    );
  }

  /** Report a settled client view to the Python view controller. */
  sendViewChange(change: {
    origin: 'user' | 'api';
    revision: number;
    state: unknown;
  }): void {
    if (this.disposed || !this.controlled) return;
    this.widget.sendMessage?.(
      JSON.stringify({ type: 'VIEW_CHANGE', ...change })
    );
  }

  /** Consume view-controller actions; queued actions are delivered immediately. */
  onViewAction(listener: (action: ViewAction) => void): () => void {
    this.viewListener = listener;
    this.viewActions.splice(0).forEach(action => listener(action));
    return () => {
      if (this.viewListener === listener) this.viewListener = undefined;
    };
  }

  /** Observe refinement separately from table updates so status does not rebuild geometry. */
  subscribeLod(listener: (loading: boolean) => void): () => void {
    return this.lod.subscribe(listener);
  }

  /** Keep conservative startup geometry hidden until measured viewport detail arrives. */
  get lodReady(): boolean {
    return (
      this.lod.ready ||
      this.spec?.layers.every(layer => layer.options.lod === undefined) === true
    );
  }

  /** Keep expensive replacement snapshots out of active wheel and pointer gestures. */
  setLodNavigating(active: boolean): void {
    this.lod.setNavigating(active);
  }

  /** Request a coalesced compound marks view only for figures carrying a server pyramid. */
  updateLod(layers: readonly LodChoice[]): void {
    if (
      this.spec?.layers.some(layer => layer.options.lod !== undefined) === true
    ) {
      this.lod.update(layers);
    }
  }

  /** Take ownership of the fetched widget; allow transport injection for conformance tests. */
  constructor(
    private readonly api: JsApiEvents,
    private readonly widget: WidgetHandle,
    makeSource?: SourceFactory,
    updateIntervalMs?: number
  ) {
    this.events = new EventRequests(widget);
    this.makeSource =
      makeSource ??
      ((table, name) =>
        new JsApiDeltaSource(
          api,
          table,
          this.performance,
          updateIntervalMs ??
            (this.spec?.layers.some(
              layer => layer.options.lod !== undefined
            ) === true
              ? 100
              : 1000),
          name
        ));
    this.lod = new LodRequests(
      widget,
      table => this.makeSource(table, 'marks'),
      (source, signal) => this.replaceMarks(source, signal),
      error => this.fail(error)
    );
  }

  /** Subscribe to status/data notifications; returns explicit listener cleanup. */
  subscribe(listener: (state: ModelState) => void): () => void {
    this.listeners.add(listener);
    listener(this.state);
    return () => this.listeners.delete(listener);
  }

  /** Return current status without copying or exposing mutable model storage. */
  getState(): ModelState {
    return this.state;
  }

  /** Validate and fetch both exports once, then start the two subscriptions. */
  async start(): Promise<void> {
    if (this.started || this.disposed) {
      throw new Error('MODEL_LIFECYCLE: already started or closed');
    }
    this.started = true;
    this.performance.markStartup('model_start');
    const exports = this.widget.exportedObjects;
    const fetching = new Set<number>();
    try {
      const message = envelope(JSON.parse(this.widget.getDataAsString()));
      if (
        exports.length !== 2 ||
        message.marks >= 2 ||
        message.keys >= 2 ||
        exports.some(reference => reference.type !== 'Table')
      ) {
        throw new Error('INVALID_MESSAGE: expected exactly two Table exports');
      }
      this.spec = message.spec;
      this.controlled = message.view;
      this.setFilterState(message.filters);
      this.arena = new MarkArena(message.spec);
      this.performance.markStartup('spec_ready');
      this.cleanup.push(
        this.widget.addEventListener(this.api.Widget.EVENT_CLOSE, () =>
          this.fail(new Error('WIDGET_CLOSED: server closed the Sonar stream'))
        ),
        this.widget.addEventListener<dh.WidgetMessageDetails>(
          this.api.Widget.EVENT_MESSAGE,
          ({ detail }) => {
            try {
              const value: unknown = JSON.parse(detail.getDataAsString());
              if (this.lod.receive(value, detail)) return;
              if (this.receiveControl(value, detail)) return;
              detail.exportedObjects.forEach(reference => reference.close());
              if (this.events.receive(value)) {
                return;
              }
            } catch (reason) {
              this.fail(
                reason instanceof Error ? reason : new Error(String(reason))
              );
              return;
            }
            this.fail(
              new Error(
                'UNSUPPORTED_MESSAGE: live spec changes are not implemented yet'
              )
            );
          }
        )
      );
      /** Fetch one owned table and retire late arrivals after model disposal. */
      const fetchTable = async (index: number): Promise<TableHandle> => {
        fetching.add(index);
        const table: unknown = await exports[index].fetch();
        this.performance.markStartup(
          index === message.marks ? 'marks_fetched' : 'keys_fetched'
        );
        if (!isTable(table)) {
          if (
            typeof table === 'object' &&
            table !== null &&
            'close' in table &&
            typeof table.close === 'function'
          ) {
            table.close();
          }
          throw new Error('INVALID_TABLE_EXPORT: expected a JS API Table');
        }

        if (this.disposed) {
          table.close();
          throw new Error('MODEL_CLOSED: table arrived after close');
        }
        this.tables.add(table);
        return table;
      };
      const [marks, keys] = await Promise.all([
        fetchTable(message.marks),
        fetchTable(message.keys),
      ]);
      if (this.disposed) throw new Error('MODEL_CLOSED: closed while fetching');
      this.attach('keys', this.makeSource(keys, 'keys'));
      if (this.disposed) {
        throw (
          this.state.error ??
          new Error('MODEL_CLOSED: closed during initialization')
        );
      }
      this.attach('marks', this.makeSource(marks, 'marks'));
      if (this.disposed) {
        throw (
          this.state.error ??
          new Error('MODEL_CLOSED: closed during initialization')
        );
      }
    } catch (error) {
      exports.forEach((reference, index) => {
        if (!fetching.has(index)) reference.close();
      });
      const failure = error instanceof Error ? error : new Error(String(error));
      this.fail(failure);
      throw failure;
    }
  }

  /** Replace the marks source only after its first snapshot, diffing unchanged rows. */
  replaceMarks(source: DeltaSource, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted === true) {
      source.close();
      return Promise.reject(new Error('MARKS_REPLACEMENT_ABORTED'));
    }
    if (this.disposed || !this.loaded.has('marks')) {
      source.close();
      return Promise.reject(new Error('MODEL_LIFECYCLE: marks are not ready'));
    }
    if (this.pending !== undefined) {
      source.close();
      return Promise.reject(
        new Error('MODEL_LIFECYCLE: a marks replacement is pending')
      );
    }
    return new Promise((resolve, reject) => {
      let installed = false;
      /** Remove cancellation ownership when a pending snapshot fails or is disposed. */
      const rejectReplacement = (error: Error): void => {
        signal?.removeEventListener('abort', abort);
        reject(error);
      };
      /** Keep the active source on pre-install failure; installed failures are terminal. */
      const fail = (error: Error): void => {
        if (installed) this.fail(error);
        else {
          source.close();
          this.pending = undefined;
          rejectReplacement(error);
        }
      };
      /** Abandon an uninstalled subscription before gesture input can trigger its decode. */
      const abort = (): void => fail(new Error('MARKS_REPLACEMENT_ABORTED'));
      this.pending = { source, reject: rejectReplacement };
      signal?.addEventListener('abort', abort, { once: true });
      try {
        source.start(update => {
          try {
            if (this.disposed) return;
            if (!installed && update.type !== 'snapshot') {
              throw new Error(
                'INVALID_DELTA_ORDER: replacement must start with a snapshot'
              );
            }
            this.apply('marks', update);
            if (this.disposed) return;
            if (!installed) {
              this.sources.get('marks')?.close();
              this.sources.set('marks', source);
              this.pending = undefined;
              installed = true;
              signal?.removeEventListener('abort', abort);
              resolve();
            }
          } catch (error) {
            fail(error instanceof Error ? error : new Error(String(error)));
          }
        }, fail);
      } catch (error) {
        fail(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  /** Handle filter and view-controller messages; returns false for other types. */
  private receiveControl(
    value: unknown,
    detail: Pick<dh.WidgetMessageDetails, 'exportedObjects'>
  ): boolean {
    if (typeof value !== 'object' || value === null || !('type' in value)) {
      return false;
    }
    const message = value as Record<string, unknown>;
    if (message.type === 'TABLES') {
      const { missing } = parseFilterState({ missing: message.missing });
      this.setFilterState({ columns: this.filters.columns, missing });
      this.replaceTables(detail).catch(reason => {
        if (
          !(reason instanceof Error && reason.message === 'TABLE_SWAP_ABORTED')
        ) {
          this.fail(
            reason instanceof Error ? reason : new Error(String(reason))
          );
        }
      });
      return true;
    }
    if (message.type === 'FILTER_ERROR') {
      detail.exportedObjects.forEach(reference => reference.close());
      this.sentFilters = '';
      this.setFilterState({
        ...this.filters,
        error: String(message.message ?? 'Invalid filter'),
      });
      return true;
    }
    if (message.type === 'VIEW_ACTION') {
      detail.exportedObjects.forEach(reference => reference.close());
      const action = parseViewAction(message);
      if (this.viewListener !== undefined) this.viewListener(action);
      else this.viewActions.push(action);
      return true;
    }
    return false;
  }

  /** Publish filter metadata changes to subscribers. */
  private setFilterState(state: FilterState): void {
    this.filters = state;
    this.filterListeners.forEach(listener => listener(state));
  }

  /**
   * Install a filtered marks/keys pair pushed by the server.
   *
   * Pending viewport requests are discarded, both new tables are subscribed
   * together, and the old tables close only after the new snapshots applied.
   */
  private async replaceTables(
    detail: Pick<dh.WidgetMessageDetails, 'exportedObjects'>
  ): Promise<void> {
    const references = detail.exportedObjects;
    this.tableSwap?.abort();
    const swap = new AbortController();
    this.tableSwap = swap;
    const retiredLod = this.lod.reset();
    if (retiredLod !== undefined) this.retired.push(retiredLod);
    if (references.length !== 2 || references.some(r => r.type !== 'Table')) {
      references.forEach(reference => reference.close());
      throw new Error('INVALID_MESSAGE: TABLES expects two Table exports');
    }
    const fetched = await Promise.all(references.map(r => r.fetch()));
    const [marks, keys] = fetched;
    if (
      !isTable(marks) ||
      !isTable(keys) ||
      swap.signal.aborted ||
      this.disposed
    ) {
      fetched.forEach(table => {
        if (isTable(table)) table.close();
      });
      if (swap.signal.aborted || this.disposed) {
        throw new Error('TABLE_SWAP_ABORTED');
      }
      throw new Error('INVALID_TABLE_EXPORT: expected JS API Tables');
    }
    const sources = {
      marks: this.makeSource(marks, 'marks'),
      keys: this.makeSource(keys, 'keys'),
    };
    try {
      await swapTables(
        sources,
        (name, update) => this.apply(name, update),
        error => this.fail(error),
        swap.signal
      );
    } catch (error) {
      marks.close();
      keys.close();
      throw error;
    }
    this.sources.get('marks')?.close();
    this.sources.get('keys')?.close();
    this.sources.set('marks', sources.marks);
    this.sources.set('keys', sources.keys);
    this.tables.forEach(table => table.close());
    this.tables.clear();
    this.tables.add(marks);
    this.tables.add(keys);
    this.retired.splice(0).forEach(table => table.close());
    if (this.tableSwap === swap) this.tableSwap = undefined;
    this.lod.resume();
  }

  /** Close listeners, pending swaps, subscriptions, tables, then the widget, exactly once. */
  close(): void {
    this.events.close();
    if (this.disposed) {
      this.listeners.clear();
      return;
    }
    this.dispose();
    this.publish({
      status: 'closed',
      rows: this.arena?.size ?? 0,
      keys: this.keys.size,
    });
    this.listeners.clear();
  }

  /** Attach one source and require its first update to be a snapshot. */
  private attach(name: 'marks' | 'keys', source: DeltaSource): void {
    this.sources.set(name, source);
    source.start(
      update => {
        if (this.disposed) return;
        if (!this.loaded.has(name) && update.type !== 'snapshot') {
          throw new Error(
            'INVALID_DELTA_ORDER: source must start with a snapshot'
          );
        }
        this.apply(name, update);
      },
      error => this.fail(error)
    );
  }

  /** Apply a transport update and notify consumers once for the completed batch. */
  private apply(name: 'marks' | 'keys', update: TableUpdate): void {
    assertNotNull(this.arena, 'MODEL_LIFECYCLE: arena not initialized');
    if (name === 'marks') {
      const start = this.performance.enabled ? performance.now() : 0;
      this.arena.apply(update);
      this.performance.record(
        update.type === 'snapshot' ? 'snapshot_apply' : 'arena_apply',
        performance.now() - start
      );
      if (update.type === 'delta') {
        this.performance.ingested(
          update.added.rowKeys.length + update.modified.rowKeys.length
        );
      }
    } else this.keys.apply(update);
    this.loaded.add(name);
    if (update.type === 'snapshot') {
      this.performance.markStartup(`${name}_snapshot_applied`);
    }
    if (this.loaded.size === 2) this.performance.markStartup('model_ready');
    this.publish({
      status: this.loaded.size === 2 ? 'ready' : 'loading',
      rows: this.arena.size,
      keys: this.keys.size,
    });
  }

  /** Surface a terminal failure while releasing all connection-owned resources. */
  private fail(error: Error): void {
    if (this.disposed) return;
    this.dispose();
    this.publish({
      status: 'error',
      rows: this.arena?.size ?? 0,
      keys: this.keys.size,
      error,
    });
  }

  /** Tear down transport ownership without closing the server's shared Python figure. */
  private dispose(): void {
    this.disposed = true;
    this.tableSwap?.abort();
    this.filterListeners.clear();
    this.viewListener = undefined;
    this.lod.close();
    this.cleanup.forEach(remove => remove());
    this.cleanup.length = 0;
    this.pending?.source.close();
    this.pending?.reject(new Error('MODEL_CLOSED: replacement cancelled'));
    this.pending = undefined;
    this.sources.forEach(source => source.close());
    this.sources.clear();
    this.tables.forEach(table => table.close());
    this.tables.clear();
    this.retired.splice(0).forEach(table => table.close());
    this.widget.close();
  }

  /** Publish one state transition to all registered model consumers. */
  private publish(state: ModelState): void {
    this.state = state;
    this.listeners.forEach(listener => listener(state));
  }
}
