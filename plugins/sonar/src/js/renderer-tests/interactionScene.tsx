import { createRoot } from 'react-dom/client';
import { createPortal } from 'react-dom';
import { SceneModel, type SceneOptions } from './entry';
import {
  ChartController,
  type TickFormatter,
} from '../src/chart/ChartController';
import type { ChartChrome } from '../src/chart/Axes';
import type { InteractionChrome } from '../src/chart/ChartInteractions';
import { hitValues } from '../src/chart/HitValues';
import Legend from '../src/chart/Legend';
import HoverOverlay from '../src/chart/HoverOverlay';
import { EventRequests } from '../src/model/EventRequests';
import styles from '../src/chart/SonarChart.css?inline';
import Axes, { Grid } from '../src/chart/Axes';
import ChartTools from '../src/chart/ChartTools';
import type { ViewState } from '../src/chart/ViewState';

/** Drive real controller hover/legend UI with production-shaped ticking keys and marks. */
export function interactionScene(
  options: SceneOptions,
  savedView?: ViewState,
  format: TickFormatter = (_axis, value) => value.toString(),
  target: HTMLElement | null = document.getElementById('chart')
): {
  controller: ChartController;
  model: SceneModel & { events: EventRequests };
  state: {
    chrome?: ChartChrome;
    interaction?: InteractionChrome;
    errors: string[];
    view?: ViewState;
  };
  messages: unknown[];
  accept: (value: boolean) => void;
  point: (slot: number) => readonly [number, number];
  close: () => void;
} {
  if (!(target instanceof HTMLDivElement)) throw new Error('Missing chart');
  const host = target;
  host.className = 'sonar-chart';
  host.tabIndex = 0;
  const stylesheet = document.createElement('style');
  stylesheet.textContent = styles;
  document.head.append(stylesheet);
  const grid = document.createElement('div');
  host.append(grid);
  const canvas = document.createElement('canvas');
  host.append(canvas);
  const overlay = document.createElement('div');
  host.append(overlay);
  const root = createRoot(overlay);
  const messages: unknown[] = [];
  let accepted = true;
  const events = new EventRequests({
    exportedObjects: [],
    getDataAsString: () => '',
    addEventListener: () => () => undefined,
    close: () => undefined,
    sendMessage: data => {
      const message = JSON.parse(String(data));
      messages.push(message);
      if (message.request !== 0) {
        queueMicrotask(() =>
          events.receive({
            type: 'EVENT_RESULT',
            request: message.request,
            accepted,
          })
        );
      }
    },
  });
  const model = Object.assign(
    new SceneModel({
      ...options,
      chart: { legend: 'right', ...options.chart },
    }),
    { events }
  );
  const state: {
    chrome?: ChartChrome;
    interaction?: InteractionChrome;
    errors: string[];
    view?: ViewState;
  } = { errors: [] };
  const render = (): void => {
    const { chrome } = state;
    const { interaction } = state;
    if (chrome === undefined || interaction === undefined) return;
    root.render(
      <>
        {createPortal(
          <Grid
            axes={chrome.axes}
            viewport={chrome.viewport}
            width={chrome.width}
            height={chrome.height}
            theme={chrome.theme}
          />,
          grid
        )}
        {model.spec.options.toolbar === true && (
          <>
            <Axes
              axes={chrome.axes}
              viewport={chrome.viewport}
              width={chrome.width}
              height={chrome.height}
              theme={chrome.theme}
            />
            <ChartTools
              streaming={chrome.streaming}
              container={{ current: host }}
              controller={{ current: controller }}
              toolbar
              contextMenu={
                model.spec.options.context_menu === true ||
                (model.spec.options.context_menu !== false &&
                  (model.spec.options.interactive ?? 'full') === 'full')
              }
              full={(model.spec.options.interactive ?? 'full') === 'full'}
              navigation={model.spec.options.interactive !== 'static'}
              initialMode={savedView?.mode}
              error={reason => state.errors.push(reason.message)}
            />
          </>
        )}
        {model.spec.options.legend !== false && (
          <Legend
            items={interaction.items}
            searchEnabled={
              typeof model.spec.options.legend_search === 'boolean'
                ? model.spec.options.legend_search
                : undefined
            }
            position={
              typeof model.spec.options.legend === 'string'
                ? model.spec.options.legend
                : 'right'
            }
            className="custom-legend"
            search={interaction.search}
            setSearch={text => controller.interactions.setSearch(text)}
            activate={(id, isolate) => {
              controller.interactions.legend(id, isolate);
            }}
            highlight={id => controller.interactions.highlight(id)}
          />
        )}
        <HoverOverlay
          chrome={chrome}
          state={interaction}
          crosshair={model.spec.options.crosshair === 'all' ? 'all' : true}
          tooltip
          unified={model.spec.options.hover === 'x_unified'}
          anchor={model.spec.options.hover_anchor}
          side={model.spec.options.hover_side}
          className="custom-tooltip"
          template={
            typeof model.spec.options.hover_template === 'string'
              ? model.spec.options.hover_template
              : undefined
          }
          format={format}
        />
      </>
    );
  };
  const controller = new ChartController(
    host,
    canvas,
    model,
    format,
    chrome => {
      state.chrome = chrome;
      host.dataset.ready = 'true';
      render();
    },
    error => {
      state.errors.push(error.message);
      host.dataset.error = error.message;
    },
    error => {
      if (error === undefined) delete host.dataset.error;
      else host.dataset.error = error.message;
    },
    interaction => {
      state.interaction = interaction;
      render();
    },
    savedView,
    view => {
      state.view = view;
    }
  );
  return {
    controller,
    model,
    state,
    messages,
    accept: (value: boolean) => {
      accepted = value;
    },
    point: (slot: number): readonly [number, number] => {
      const { chrome } = state;
      if (chrome === undefined) throw new Error('Chart not ready');
      const layerId = model.arena.columns.get('Layer')?.[slot];
      const layer = model.spec.layers.find(
        value => value.id === Number(layerId)
      );
      const pane = model.spec.panes.find(value =>
        value.layers.includes(Number(layerId))
      );
      if (layer === undefined || pane === undefined) {
        throw new Error('Missing layer');
      }
      const chartAxes = chrome.axes
        .filter(axis => axis.pane === pane.id)
        .map(axis => ({ ...axis, id: axis.name ?? axis.id }));
      const axes = new Map(
        chartAxes.map(axis => [
          axis.id,
          {
            definition: {
              type: axis.scale.type,
              side: axis.side,
              options: axis.options,
            },
            dimension: axis.dimension,
            channel: layer.channels[axis.dimension],
            layers: [],
            positions: new Map<bigint, number>(),
            labels: axis.categories,
            automatic: axis.scale,
          },
        ])
      );
      const hit = hitValues(
        slot,
        layer,
        model.arena,
        model.keys,
        axes,
        chartAxes,
        (_axis, value) => value.toString()
      );
      if (hit === undefined) throw new Error('Missing hit');
      const viewport = chartAxes[0]?.viewport ?? chrome.viewport;
      return [
        viewport.x + hit.x * viewport.width,
        viewport.y + (1 - hit.y) * viewport.height,
      ];
    },
    close: () => {
      controller.close();
      events.close();
      root.unmount();
    },
  };
}
