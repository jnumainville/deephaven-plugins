/** @jest-environment node */
import line from '../../../../test/golden/line.json';
import scatter from '../../../../test/golden/scatter.json';
import bar from '../../../../test/golden/bar.json';
import area from '../../../../test/golden/area.json';
import ohlc from '../../../../test/golden/ohlc.json';
import candlestick from '../../../../test/golden/candlestick.json';
import histogram from '../../../../test/golden/histogram.json';
import heatmap from '../../../../test/golden/heatmap.json';
import { spec } from './fixtures';
import { validateSpec } from '../spec/validateSpec';

it.each([line, scatter, bar, area, ohlc, candlestick, histogram, heatmap])(
  'accepts the real Python constructor golden for $spec.layers.0.mark',
  value => {
    expect(validateSpec(value.spec)).toEqual(value.spec);
  }
);

it('rejects unsupported versions, malformed layouts, axis references and slot aliasing', () => {
  const original = spec();
  const invalid = [
    { ...original, version: 2 },
    { ...original, layers: [original.layers[0], original.layers[0]] },
    { ...original, layout: { ...original.layout, pane: 'absent' } },
    { ...original, levels: [0, -1] },
    { ...original, layers: [{ ...original.layers[0], y_axis: 'absent' }] },
    {
      ...original,
      layers: [
        {
          ...original.layers[0],
          channels: {
            x: { column: 'X', slot: 'RowIdHi', type: 'i64', dtype: 'long' },
          },
        },
      ],
    },
  ];
  invalid.forEach(value =>
    expect(() => validateSpec(value)).toThrow('INVALID_SPEC')
  );
});
