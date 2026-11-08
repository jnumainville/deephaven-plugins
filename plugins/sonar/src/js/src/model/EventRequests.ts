import type { WidgetHandle } from '../transport/jsapi/JsApiEvents';

/** Bound callback acknowledgements to this widget and reject pending work on close. */
export class EventRequests {
  private next = 0;

  private closed = false;

  private readonly pending = new Map<
    number,
    {
      resolve: (accepted: boolean) => void;
      reject: (error: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();

  constructor(private readonly widget: WidgetHandle) {}

  send(
    name: string,
    layer: number,
    payload: unknown,
    acknowledge = false
  ): Promise<boolean> {
    if (this.closed) return Promise.reject(new Error('MODEL_CLOSED'));
    if (this.widget.sendMessage === undefined) {
      return Promise.reject(new Error('EVENT_TRANSPORT_UNAVAILABLE'));
    }
    if (this.pending.size >= 32) {
      return Promise.reject(new Error('EVENT_BACKPRESSURE'));
    }
    if (acknowledge) this.next += 1;
    const request = acknowledge ? this.next : 0;
    const data = JSON.stringify({
      type: 'EVENT',
      name,
      layer,
      payload,
      request,
    });
    if (!acknowledge) {
      this.widget.sendMessage(data);
      return Promise.resolve(true);
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(request);
        reject(
          new Error('EVENT_TIMEOUT: callback acknowledgement did not arrive')
        );
      }, 10000);
      this.pending.set(request, { resolve, reject, timer });
      try {
        this.widget.sendMessage?.(data);
      } catch (reason) {
        clearTimeout(timer);
        this.pending.delete(request);
        reject(reason instanceof Error ? reason : new Error(String(reason)));
      }
    });
  }

  receive(value: unknown): boolean {
    if (
      value === null ||
      typeof value !== 'object' ||
      !('type' in value) ||
      value.type !== 'EVENT_RESULT'
    ) {
      return false;
    }
    if (
      !('request' in value) ||
      typeof value.request !== 'number' ||
      !('accepted' in value) ||
      typeof value.accepted !== 'boolean'
    ) {
      throw new Error('INVALID_EVENT_RESULT');
    }
    const pending = this.pending.get(value.request);
    if (pending === undefined) throw new Error('UNKNOWN_EVENT_RESULT');
    clearTimeout(pending.timer);
    this.pending.delete(value.request);
    pending.resolve(value.accepted);
    return true;
  }

  close(): void {
    this.closed = true;
    for (const pending of this.pending.values()) {
      clearTimeout(pending.timer);
      pending.reject(new Error('MODEL_CLOSED'));
    }
    this.pending.clear();
  }
}
