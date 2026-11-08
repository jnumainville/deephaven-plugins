/** @jest-environment node */
import { RenderErrors } from '../chart/RenderErrors';

it('reports editable errors, clears on success, and keeps resource/transport failures terminal', () => {
  const terminal = jest.fn();
  const visual = jest.fn();
  const errors = new RenderErrors(terminal, visual);
  const invalid = new Error('INVALID_THEME: invalid color leminchiffon');
  errors.report(invalid);
  errors.report(invalid);
  expect(visual).toHaveBeenCalledTimes(1);
  expect(visual).toHaveBeenCalledWith(invalid);
  expect(terminal).not.toHaveBeenCalled();
  errors.clear();
  expect(visual).toHaveBeenLastCalledWith(undefined);
  errors.report(new Error('INVALID_STYLE: unsupported symbol'));
  expect(terminal).not.toHaveBeenCalled();
  errors.report(new Error('GPU_ERROR: device validation failure'));
  expect(terminal).toHaveBeenCalledTimes(1);
  errors.report(new Error('MODEL_FAILED'));
  expect(terminal).toHaveBeenCalledTimes(2);
});
