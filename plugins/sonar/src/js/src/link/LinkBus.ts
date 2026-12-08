import type { Json } from '../spec/sonar-spec';
import type { Scalar } from '../render/values';

/** What one figure syncs with other figures sharing the same page-level link name. */
export interface LinkOptions {
  readonly name: string;
  /** Axis names whose ranges sync; names match across figures, not pane positions. */
  readonly axes: readonly string[];
  /** Sync crosshair coordinates on linked axes and the hovered group. */
  readonly hover: boolean;
}

/** Exact wall-clock bounds for one named axis, or a return to automatic ranging. */
export type LinkedRange =
  | 'auto'
  | { readonly min: Scalar; readonly max: Scalar };

/** Wall-clock pointer coordinates by axis name plus the hovered group's `by` values. */
export interface LinkedHover {
  readonly coordinates: Readonly<Record<string, Scalar>>;
  readonly group?: Readonly<Record<string, string | null>>;
}

export type LinkMessage =
  | {
      readonly kind: 'range';
      readonly axes: Readonly<Record<string, LinkedRange>>;
    }
  | { readonly kind: 'hover'; readonly hover?: LinkedHover };

type Listener = (message: LinkMessage) => void;

/** One link name's members and the latest non-automatic range per axis name. */
interface LinkChannel {
  readonly members: Set<Listener>;
  readonly ranges: Map<string, LinkedRange>;
}

const channels = new Map<string, LinkChannel>();

/** Normalize a spec `link` option; a plain name links x axes and hover. */
export function parseLink(value: Json | undefined): LinkOptions | undefined {
  if (value == null) return undefined;
  if (typeof value === 'string') {
    if (value.trim() === '') {
      throw new Error('INVALID_OPTION: link name must be non-empty');
    }
    return { name: value, axes: ['x'], hover: true };
  }
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('INVALID_OPTION: link must be a name or link options');
  }
  const { name, axes = ['x'], hover = true, selection, visibility } = value;
  if (typeof name !== 'string' || name.trim() === '') {
    throw new Error('INVALID_OPTION: link name must be non-empty');
  }
  if (
    !Array.isArray(axes) ||
    axes.length === 0 ||
    axes.some(axis => typeof axis !== 'string' || axis === '') ||
    new Set(axes).size !== axes.length
  ) {
    throw new Error('INVALID_OPTION: link axes must be unique axis names');
  }
  if (typeof hover !== 'boolean') {
    throw new Error('INVALID_OPTION: link hover must be a boolean');
  }
  if (selection === true || visibility === true) {
    throw new Error(
      'UNSUPPORTED_OPTION: link selection/visibility syncing is not implemented'
    );
  }
  return { name, axes: axes.map(String), hover };
}

/**
 * Join a page-level link group. Messages reach every other member synchronously;
 * the sender never receives its own message. The latest manual range per axis is
 * retained so late joiners can adopt the group's current view.
 */
export function joinLink(
  name: string,
  listener: Listener
): {
  publish: (message: LinkMessage) => void;
  retained: () => ReadonlyMap<string, LinkedRange>;
  leave: () => void;
} {
  let channel = channels.get(name);
  if (channel === undefined) {
    channel = { members: new Set(), ranges: new Map() };
    channels.set(name, channel);
  }
  const joined = channel;
  joined.members.add(listener);
  return {
    publish: message => {
      if (!joined.members.has(listener)) return;
      if (message.kind === 'range') {
        for (const [axis, range] of Object.entries(message.axes)) {
          if (range === 'auto') joined.ranges.delete(axis);
          else joined.ranges.set(axis, range);
        }
      }
      [...joined.members]
        .filter(member => member !== listener)
        .forEach(member => member(message));
    },
    retained: () => new Map(joined.ranges),
    leave: () => {
      joined.members.delete(listener);
      if (joined.members.size === 0 && channels.get(name) === joined) {
        channels.delete(name);
      }
    },
  };
}
