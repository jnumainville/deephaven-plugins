import { useEffect, useState, type RefObject } from 'react';
import {
  vsMove,
  vsZoomIn,
  vsInspect,
  vsDiscard,
  vsClearAll,
  vsDeviceCamera,
  vsScreenFull,
  vsDebugPause,
  vsDebugStart,
} from '@deephaven/icons';
import { FontAwesomeIcon } from '@fortawesome/react-fontawesome';
import type { ChartController } from './ChartController';
import type { HitResult } from './HitValues';
import type { NavigationMode } from './ViewState';
import type { StreamingControl } from '../render/StreamingAxis';

const icons = {
  pan: vsMove,
  zoom: vsZoomIn,
  select: vsInspect,
  reset: vsDiscard,
  clear: vsClearAll,
  png: vsDeviceCamera,
  fullscreen: vsScreenFull,
} as const;

/** Small chart-owned controls; no polling, new tables or subscriptions. */
export default function ChartTools({
  container,
  controller,
  full,
  toolbar,
  contextMenu,
  className,
  navigation = true,
  error,
  initialMode = 'pan',
  streaming = [],
}: {
  container: RefObject<HTMLDivElement>;
  controller: RefObject<ChartController | undefined>;
  full: boolean;
  toolbar: boolean;
  contextMenu: boolean;
  className?: string;
  navigation?: boolean;
  error: (error: Error) => void;
  initialMode?: NavigationMode;
  streaming?: readonly StreamingControl[];
}): JSX.Element {
  const [mode, setMode] = useState<NavigationMode>(
    initialMode === 'select' && !full ? 'pan' : initialMode
  );
  const [menu, setMenu] = useState<{ x: number; y: number }>();
  const [busy, setBusy] = useState(false);
  const [hit, setHit] = useState<HitResult>();
  useEffect(() => {
    const element = container.current;
    if (!contextMenu || element === null) return undefined;
    /** Observe the real plot surface without placing an input-blocking overlay above it. */
    let active = true;
    let generation = 0;
    const open = (event: MouseEvent): void => {
      if (
        event.target instanceof Element &&
        event.target.closest('[data-sonar-chrome]')
      ) {
        return;
      }
      event.preventDefault();
      generation += 1;
      const request = generation;
      setHit(undefined);
      const rect = element.getBoundingClientRect();
      setMenu({
        x: Math.max(0, Math.min(rect.width - 180, event.clientX - rect.left)),
        y: Math.max(0, Math.min(rect.height - 180, event.clientY - rect.top)),
      });
      controller.current?.interactions
        .contextHit(event.clientX, event.clientY)
        .then(value => {
          if (active && request === generation) setHit(value);
        })
        .catch(reason => {
          if (active) {
            error(reason instanceof Error ? reason : new Error(String(reason)));
          }
        });
    };
    const dismiss = (event: PointerEvent): void => {
      if (
        event.target instanceof Element &&
        event.target.closest('.sonar-context-menu')
      ) {
        return;
      }
      generation += 1;
      setMenu(undefined);
    };
    element.addEventListener('contextmenu', open);
    document.addEventListener('pointerdown', dismiss);
    return () => {
      active = false;
      element.removeEventListener('contextmenu', open);
      document.removeEventListener('pointerdown', dismiss);
    };
  }, [container, controller, contextMenu, error]);
  /** Keep rejected browser permissions and failed exports visible to the user. */
  const run = (action: () => void | Promise<void>): void => {
    Promise.resolve()
      .then(action)
      .catch(reason =>
        error(reason instanceof Error ? reason : new Error(String(reason)))
      );
  };
  /** Trigger a user-owned download, releasing the temporary object URL afterward. */
  const download = async (): Promise<void> => {
    const { current } = controller;
    if (current == null || busy) return;
    setBusy(true);
    try {
      const blob = await current.png();
      const url = URL.createObjectURL(blob);
      const link = document.createElement('a');
      link.href = url;
      link.download = 'sonar.png';
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } finally {
      setBusy(false);
    }
  };
  return (
    <>
      {toolbar && (
        <div
          className={`sonar-toolbar ${className ?? ''}`}
          data-sonar-chrome
          role="toolbar"
          aria-label="Chart controls"
        >
          {navigation &&
            (
              ['pan', 'zoom', ...(full ? ['select'] : [])] as NavigationMode[]
            ).map(value => (
              <button
                type="button"
                key={value}
                aria-pressed={mode === value}
                aria-label={
                  { pan: 'Pan', zoom: 'Box zoom', select: 'Box select' }[value]
                }
                title={
                  { pan: 'Pan', zoom: 'Box zoom', select: 'Box select' }[value]
                }
                data-testid={`toolbar-${value}`}
                onClick={() => {
                  setMode(value);
                  controller.current?.controls.setMode(value);
                }}
              >
                <FontAwesomeIcon icon={icons[value]} />
              </button>
            ))}
          {full && (
            <button
              type="button"
              data-testid="toolbar-clear"
              aria-label="Clear selection"
              title="Clear selection"
              onClick={() => controller.current?.controls.clear()}
            >
              <FontAwesomeIcon icon={icons.clear} />
            </button>
          )}
          <button
            type="button"
            data-testid="toolbar-reset"
            aria-label="Reset axes"
            title="Reset axes"
            onClick={() => controller.current?.controls.reset()}
          >
            <FontAwesomeIcon icon={icons.reset} />
          </button>
          {navigation &&
            streaming.map(axis => (
              <div
                className="sonar-streaming-tools"
                key={axis.id}
                role="group"
                aria-label={`${axis.label} streaming`}
                data-testid="streaming-axis"
              >
                <span className="sonar-streaming-label">{axis.label}</span>
                <button
                  type="button"
                  data-testid="toolbar-follow"
                  aria-label={`${
                    axis.following ? 'Pause' : 'Resume'
                  } following ${axis.label}`}
                  title={`${axis.following ? 'Pause' : 'Resume'} following ${
                    axis.label
                  }`}
                  aria-pressed={axis.following}
                  onClick={() =>
                    run(() => controller.current?.controls.follow(axis.id))
                  }
                >
                  <FontAwesomeIcon
                    icon={axis.following ? vsDebugPause : vsDebugStart}
                  />
                </button>
                {axis.buttons.map(button => (
                  <button
                    type="button"
                    key={button.label}
                    data-testid="toolbar-range"
                    aria-label={`${axis.label}: ${button.label}`}
                    aria-pressed={axis.following && axis.window === button.span}
                    onClick={() =>
                      run(
                        () =>
                          controller.current?.controls.follow(
                            axis.id,
                            button.span
                          )
                      )
                    }
                  >
                    {button.label.replace(/^PT?/, '').toLowerCase()}
                  </button>
                ))}
              </div>
            ))}
          <button
            type="button"
            data-testid="toolbar-png"
            aria-label="Download PNG"
            title="Download PNG"
            disabled={busy}
            onClick={() => run(download)}
          >
            <FontAwesomeIcon icon={icons.png} />
          </button>
          <button
            type="button"
            data-testid="toolbar-fullscreen"
            aria-label="Toggle fullscreen"
            title="Toggle fullscreen"
            onClick={() =>
              run(async () => {
                if (document.fullscreenElement === container.current) {
                  await document.exitFullscreen();
                } else await container.current?.requestFullscreen();
              })
            }
          >
            <FontAwesomeIcon icon={icons.fullscreen} />
          </button>
        </div>
      )}
      {contextMenu && menu !== undefined && (
        <div
          className="sonar-context-menu"
          data-sonar-chrome
          role="menu"
          tabIndex={-1}
          style={{ left: Math.max(0, menu.x), top: Math.max(0, menu.y) }}
          onKeyDown={event => {
            if (event.key === 'Escape') setMenu(undefined);
          }}
        >
          <button
            type="button"
            role="menuitem"
            onClick={() => {
              controller.current?.controls.reset();
              setMenu(undefined);
            }}
          >
            Reset
          </button>
          <button
            type="button"
            role="menuitem"
            onClick={() => {
              run(download);
              setMenu(undefined);
            }}
          >
            Download PNG
          </button>
          {hit !== undefined && (
            <>
              <button
                type="button"
                role="menuitem"
                onClick={() => {
                  run(() =>
                    navigator.clipboard.writeText(JSON.stringify(hit.values))
                  );
                  setMenu(undefined);
                }}
              >
                Copy value
              </button>
              <button
                type="button"
                role="menuitem"
                onClick={() => {
                  run(() =>
                    navigator.clipboard.writeText(JSON.stringify(hit.group))
                  );
                  setMenu(undefined);
                }}
              >
                Copy group
              </button>
              <button
                type="button"
                role="menuitem"
                onClick={() => {
                  run(
                    () =>
                      controller.current?.interactions.legend(
                        `${hit.layer}/0/${hit.groupId}`
                      )
                  );
                  setMenu(undefined);
                }}
              >
                Hide group
              </button>
            </>
          )}
          <button
            type="button"
            role="menuitem"
            onClick={() => setMenu(undefined)}
          >
            Close
          </button>
        </div>
      )}
    </>
  );
}
