import { PluginType, type WidgetPlugin } from '@deephaven/plugin';
import type { dh } from '@deephaven/jsapi-types';
import SonarView from './SonarView';
import SonarPanel from './SonarPanel';

const SonarPlugin: WidgetPlugin<dh.Widget> = {
  name: '@deephaven/js-plugin-sonar',
  title: 'Sonar',
  type: PluginType.WIDGET_PLUGIN,
  supportedTypes: 'deephaven.plot.sonar.Figure',
  component: SonarView,
  panelComponent: SonarPanel,
};

export default SonarPlugin;
