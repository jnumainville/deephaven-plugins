import type { useLayoutManager } from '@deephaven/dashboard';
import type {
  LinkColumn,
  LinkPointOptions,
} from '@deephaven/dashboard-core-plugins/dist/linker/LinkerUtils';
import type { LinkTargetProps } from '@deephaven/dashboard-core-plugins/dist/linker/LinkerEvent';

export type { LinkFilterMap } from '@deephaven/dashboard-core-plugins/dist/linker/LinkerUtils';
export type { LinkTargetProps };

/** The dashboard's golden-layout event hub. */
type EventHub = ReturnType<typeof useLayoutManager>['eventHub'];

/*
 * The dashboard Linker listens for these golden-layout events, but
 * dashboard-core-plugins (through 1.35) does not export their emitters from its
 * entry point. The emitters are plain `eventHub.emit(name, ...args)` calls, so we
 * send the same events directly instead of bundling a private module copy.
 */
const REGISTER_TARGET = 'LinkerEvent.REGISTER_TARGET';
const LINK_POINT_SELECTED = 'LinkerEvent.LINK_POINT_SELECTED';

/** Register (or with null, unregister) a widget as a linker filter target. */
export function emitRegisterLinkTarget(
  eventHub: EventHub,
  sourceId: string,
  props: LinkTargetProps | null
): void {
  eventHub.emit(REGISTER_TARGET, sourceId, props);
}

/** Report a column the user picked as a link end point on this widget. */
export function emitLinkPointSelected(
  eventHub: EventHub,
  sourceId: string,
  column: LinkColumn,
  options: LinkPointOptions
): void {
  eventHub.emit(LINK_POINT_SELECTED, sourceId, column, options);
}
