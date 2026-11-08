import { EventRequests } from '../model/EventRequests';
import type { WidgetHandle } from '../transport/jsapi/JsApiEvents';

it('sends no reference exports, accepts cancellation and rejects pending requests on close', async () => {
  const widget: WidgetHandle = {
    exportedObjects: [],
    getDataAsString: () => '',
    addEventListener: jest.fn(),
    close: jest.fn(),
    sendMessage: jest.fn(),
  };
  const events = new EventRequests(widget);
  const reply = events.send(
    'on_legend_click',
    0,
    { group: { Sym: 'A' } },
    true
  );
  expect(widget.sendMessage).toHaveBeenCalledWith(
    JSON.stringify({
      type: 'EVENT',
      name: 'on_legend_click',
      layer: 0,
      payload: { group: { Sym: 'A' } },
      request: 1,
    })
  );
  expect(
    events.receive({ type: 'EVENT_RESULT', request: 1, accepted: false })
  ).toBe(true);
  await expect(reply).resolves.toBe(false);
  const pending = events.send('on_legend_click', 0, {}, true);
  events.close();
  await expect(pending).rejects.toThrow('MODEL_CLOSED');
  expect(events.receive({ type: 'FIGURE' })).toBe(false);
});
