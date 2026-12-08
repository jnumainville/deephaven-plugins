import type { DeltaSource, TableUpdate } from '../transport/DeltaSource';

/** The two transport tables a figure subscribes to. */
export type TableName = 'marks' | 'keys';

/**
 * Start a replacement keys and marks source together and install them atomically.
 *
 * Updates are buffered until both sources delivered their first snapshot, then
 * the keys queue is applied before the marks queue so marks never reference a
 * group the key index has not seen. Later updates flow straight to `apply`.
 * The promise resolves once installed; failures before that reject and close
 * both sources, failures after it go to `fail`.
 */
export function swapTables(
  sources: Readonly<Record<TableName, DeltaSource>>,
  apply: (name: TableName, update: TableUpdate) => void,
  fail: (error: Error) => void,
  signal: AbortSignal
): Promise<void> {
  const queues: Record<TableName, TableUpdate[]> = { keys: [], marks: [] };
  let installed = false;
  let settled = false;
  return new Promise((resolve, reject) => {
    /** Close both sources and reject, once, if the swap never installed. */
    const abandon = (error: Error): void => {
      if (settled) return;
      settled = true;
      sources.keys.close();
      sources.marks.close();
      reject(error);
    };
    /** Route an error to the right owner depending on whether the swap installed. */
    const onError = (error: Error): void => {
      if (installed) fail(error);
      else abandon(error);
    };
    /** Apply both queues in key-then-marks order once each has its snapshot. */
    const installWhenReady = (): void => {
      if (queues.keys.length === 0 || queues.marks.length === 0) return;
      signal.removeEventListener('abort', onAbort);
      installed = true;
      settled = true;
      (['keys', 'marks'] as const).forEach(name => {
        queues[name].forEach(update => apply(name, update));
        queues[name].length = 0;
      });
      resolve();
    };
    /** Buffer or forward one update from either source. */
    const receive = (name: TableName, update: TableUpdate): void => {
      if (settled && !installed) return;
      try {
        if (installed) {
          apply(name, update);
          return;
        }
        if (queues[name].length === 0 && update.type !== 'snapshot') {
          throw new Error(
            'INVALID_DELTA_ORDER: replacement must start with a snapshot'
          );
        }
        queues[name].push(update);
        installWhenReady();
      } catch (error) {
        onError(error instanceof Error ? error : new Error(String(error)));
      }
    };
    /** Abandon a swap superseded by newer tables or model disposal. */
    const onAbort = (): void => abandon(new Error('TABLE_SWAP_ABORTED'));
    if (signal.aborted) {
      onAbort();
      return;
    }
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      sources.keys.start(update => receive('keys', update), onError);
      sources.marks.start(update => receive('marks', update), onError);
    } catch (error) {
      onError(error instanceof Error ? error : new Error(String(error)));
    }
  });
}
