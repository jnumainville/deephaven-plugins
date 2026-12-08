/* eslint-disable jsx-a11y/no-noninteractive-tabindex -- The chart must receive keyboard focus for Escape and navigation controls. */
import { useEffect, useMemo, useRef, useState } from 'react';
import { useSelector } from 'react-redux';
import { getSettings, type RootState } from '@deephaven/redux';
import { useApi } from '@deephaven/jsapi-bootstrap';
import type { SonarModel } from '../model/SonarModel';
import { ChartController } from './ChartController';
import type { ChartChrome } from './Axes';
import { tickFormatter } from './ticks';
import Axes, { Grid } from './Axes';
import styles from './SonarChart.css?inline';
import BenchmarkHud from './BenchmarkHud';
import Colorbars from './Colorbars';
import Legend from './Legend';
import HoverOverlay from './HoverOverlay';
import type { InteractionChrome } from './ChartInteractions';
import ChartTools from './ChartTools';
import type { ViewState } from './ViewState';

/** Browser boundary: owns the canvas/chrome, while the parent retains model ownership. */
export default function SonarChart({
  model,
  onError,
  savedView,
  saveView,
}: {
  model: SonarModel;
  onError: (error: Error) => void;
  savedView?: ViewState;
  saveView?: (view: ViewState) => void;
}): JSX.Element {
  const api = useApi();
  const settings = useSelector(getSettings<RootState>);
  const container = useRef<HTMLDivElement>(null);
  const canvas = useRef<HTMLCanvasElement>(null);
  const controller = useRef<ChartController>();
  const [chrome, setChrome] = useState<ChartChrome>();
  const [error, setError] = useState<Error>();
  const [toolError, setToolError] = useState<Error>();
  const [refining, setRefining] = useState(false);
  const [detailReady, setDetailReady] = useState(model.lodReady);
  const [interaction, setInteraction] = useState<InteractionChrome>();
  const format = useMemo(
    () =>
      tickFormatter(
        api,
        settings.timeZone || Intl.DateTimeFormat().resolvedOptions().timeZone,
        settings.defaultDateTimeFormat || 'yyyy-MM-dd HH:mm:ss',
        settings.defaultDecimalFormatOptions?.defaultFormatString ??
          '#,##0.######',
        settings.defaultIntegerFormatOptions?.defaultFormatString ?? '#,##0'
      ),
    [
      api,
      settings.timeZone,
      settings.defaultDateTimeFormat,
      settings.defaultDecimalFormatOptions?.defaultFormatString,
      settings.defaultIntegerFormatOptions?.defaultFormatString,
    ]
  );
  const formatter = useRef(format);
  formatter.current = format;
  const failure = useRef(onError);
  failure.current = onError;
  const initialView = useRef(savedView);
  const save = useRef(saveView);
  save.current = saveView;
  const interactive = model.spec?.options.interactive ?? 'full';
  const classes = model.spec?.options.class_names;
  /** Read named chrome classes without coercing malformed JSON into CSS names. */
  const chromeClass = (name: string): string | undefined => {
    if (
      classes === null ||
      typeof classes !== 'object' ||
      Array.isArray(classes)
    ) {
      return undefined;
    }
    const value = classes[name];
    return typeof value === 'string' ? value : undefined;
  };
  useEffect(() => {
    const element = container.current;
    const surface = canvas.current;
    if (element === null || surface === null) return undefined;
    setError(undefined);
    const current = new ChartController(
      element,
      surface,
      model,
      formatter.current,
      value => {
        setChrome(value);
        setDetailReady(model.lodReady);
      },
      reason => {
        setError(reason);
        failure.current(reason);
      },
      setError,
      setInteraction,
      initialView.current,
      view => save.current?.(view)
    );
    controller.current = current;
    return () => {
      current.close();
      controller.current = undefined;
    };
  }, [model]);
  useEffect(() => {
    controller.current?.setFormatter(format);
  }, [format]);
  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const remove = model.subscribeLod(loading => {
      clearTimeout(timer);
      if (loading) timer = setTimeout(() => setRefining(true), 150);
      else setRefining(false);
    });
    return () => {
      clearTimeout(timer);
      remove();
    };
  }, [model]);
  return (
    <div
      ref={container}
      className={`sonar-chart ${
        typeof model.spec?.options.class_name === 'string'
          ? model.spec.options.class_name
          : ''
      }`}
      data-testid="sonar-chart"
      aria-label="Sonar chart"
      aria-busy={
        error === undefined &&
        (refining || !detailReady || chrome === undefined)
      }
      data-initial-loading={
        error === undefined && (!detailReady || chrome === undefined)
      }
      role="region"
      tabIndex={0}
      style={
        chrome === undefined
          ? undefined
          : {
              backgroundColor: `rgba(${chrome.theme.background
                .slice(0, 3)
                .map(value => value * 255)
                .join(',')},${chrome.theme.background[3]})`,
            }
      }
    >
      <style>{styles}</style>
      {chrome !== undefined && error === undefined && (
        <ChartTools
          streaming={chrome?.streaming}
          container={container}
          controller={controller}
          full={interactive === 'full'}
          toolbar={
            model.spec?.options.toolbar === true ||
            (model.spec?.options.toolbar !== false && interactive !== 'static')
          }
          contextMenu={
            model.spec?.options.context_menu === true ||
            (model.spec?.options.context_menu !== false &&
              interactive === 'full')
          }
          className={chromeClass('toolbar')}
          initialMode={initialView.current?.mode}
          navigation={interactive !== 'static'}
          error={setToolError}
        />
      )}
      {toolError !== undefined && (
        <div className="sonar-tool-error" data-sonar-chrome role="alert">
          {toolError.message}
          <button type="button" onClick={() => setToolError(undefined)}>
            Dismiss
          </button>
        </div>
      )}
      <BenchmarkHud
        container={container}
        monitor={model.performance}
        enabled={model.spec?.options.performance_hud === true}
      />
      {(refining || !detailReady || chrome === undefined) &&
        error === undefined && (
          <div
            className={`sonar-refining ${chromeClass('loading') ?? ''}`}
            data-sonar-chrome
            role="status"
            aria-label={
              !detailReady ? 'Loading chart' : 'Updating chart detail'
            }
            title={!detailReady ? 'Loading chart' : 'Updating chart detail'}
          >
            <span className="sonar-refining-spinner" aria-hidden="true" />
          </div>
        )}
      {chrome !== undefined && error === undefined && (
        <Grid
          axes={chrome.axes}
          viewport={chrome.viewport}
          width={chrome.width}
          height={chrome.height}
          theme={chrome.theme}
        />
      )}
      {chrome !== undefined &&
        interaction !== undefined &&
        error === undefined && (
          <>
            {model.spec?.options.legend !== false && (
              <Legend
                items={interaction.items}
                searchEnabled={
                  typeof model.spec?.options.legend_search === 'boolean'
                    ? model.spec.options.legend_search
                    : undefined
                }
                position={
                  typeof model.spec?.options.legend === 'string'
                    ? model.spec.options.legend
                    : 'right'
                }
                className={chromeClass('legend')}
                search={interaction.search}
                setSearch={text =>
                  controller.current?.interactions.setSearch(text)
                }
                activate={(id, isolate) => {
                  controller.current?.interactions.legend(id, isolate);
                }}
                highlight={id => controller.current?.interactions.highlight(id)}
              />
            )}
            <HoverOverlay
              state={interaction}
              chrome={chrome}
              crosshair={
                model.spec?.options.crosshair === 'all'
                  ? 'all'
                  : model.spec?.options.crosshair === true
              }
              tooltip={model.spec?.options.tooltip !== false}
              unified={model.spec?.options.hover === 'x_unified'}
              anchor={model.spec?.options.hover_anchor}
              side={model.spec?.options.hover_side}
              template={
                typeof model.spec?.options.hover_template === 'string'
                  ? model.spec.options.hover_template
                  : undefined
              }
              className={chromeClass('tooltip')}
              format={format}
            />
          </>
        )}
      {chrome !== undefined && error === undefined && (
        <Colorbars
          bars={chrome.colorbars ?? []}
          className={chromeClass('colorbar')}
        />
      )}
      <canvas
        ref={canvas}
        data-testid="sonar-canvas"
        aria-label="Chart marks"
      />
      {chrome !== undefined && error === undefined && (
        <Axes
          axes={chrome.axes}
          viewport={chrome.viewport}
          width={chrome.width}
          height={chrome.height}
          theme={chrome.theme}
          className={chromeClass('axes')}
        />
      )}
      {error !== undefined && (
        <div role="alert" className="sonar-chart-message">
          Sonar: {error.message}
        </div>
      )}
      {chrome === undefined && error === undefined && (
        <div role="status" className="sonar-chart-message">
          Initializing WebGPU...
        </div>
      )}
    </div>
  );
}
