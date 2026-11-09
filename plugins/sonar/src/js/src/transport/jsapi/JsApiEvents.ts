import type { dh } from '@deephaven/jsapi-types';

/** The JS API event constants used by Sonar; no global/runtime API dependency. */
export interface JsApiEvents {
  readonly Table: Pick<
    typeof dh.Table,
    'EVENT_UPDATED' | 'EVENT_DISCONNECT' | 'EVENT_REQUEST_FAILED'
  >;
  readonly Widget: Pick<typeof dh.Widget, 'EVENT_CLOSE' | 'EVENT_MESSAGE'>;
}

/** Only subscription operations Sonar uses; real JS API objects satisfy this shape. */
export type SubscriptionHandle = Pick<
  dh.TableSubscription,
  'addEventListener' | 'close'
>;

/** A borrowed native table, narrowed to the operations used by this transport. */
export interface TableHandle {
  readonly columns: dh.Column[];
  readonly isRefreshing?: boolean;
  readonly size?: number;
  createViewportSubscription?: (
    options: dh.ViewportSubscriptionOptions
  ) => SubscriptionHandle;
  subscribe: (
    columns: dh.Column[],
    updateIntervalMs?: number
  ) => SubscriptionHandle;
  addEventListener: dh.Table['addEventListener'];
  close: () => void;
}

/** Narrow native tables without relying on constructors shared across plugin bundles. */
export function isTable(value: unknown): value is TableHandle {
  return (
    typeof value === 'object' &&
    value !== null &&
    'columns' in value &&
    Array.isArray(value.columns) &&
    'subscribe' in value &&
    typeof value.subscribe === 'function' &&
    'close' in value &&
    typeof value.close === 'function' &&
    'addEventListener' in value &&
    typeof value.addEventListener === 'function'
  );
}

/** Connection-owned widget methods, without unrelated JS API operations. */
export type WidgetHandle = Pick<
  dh.Widget,
  'exportedObjects' | 'getDataAsString' | 'addEventListener' | 'close'
> &
  Partial<Pick<dh.Widget, 'sendMessage'>>;
