/** Validate public cadence options before creating any timers or GPU resources. */
export function renderCadence(options: Readonly<Record<string, unknown>>): {
  frame: number;
  tick: number;
} {
  const fps = options.max_fps;
  if (
    fps !== undefined &&
    (typeof fps !== 'number' || !Number.isFinite(fps) || fps <= 0)
  ) {
    throw new Error('INVALID_OPTION: max_fps must be a positive finite number');
  }
  const render = options.render_on ?? 'tick';
  let tick = 0;
  if (render !== 'tick') {
    if (typeof render !== 'string' || !/^interval:[1-9]\d*ms$/.test(render)) {
      throw new Error(
        'INVALID_OPTION: render_on must be tick or interval:<positive integer>ms'
      );
    }
    tick = Number(render.slice(9, -2));
    if (!Number.isSafeInteger(tick) || tick > 2147483647) {
      throw new Error(
        'INVALID_OPTION: render interval exceeds browser timer limit'
      );
    }
  }
  return { frame: typeof fps === 'number' ? 1000 / fps : 0, tick };
}
