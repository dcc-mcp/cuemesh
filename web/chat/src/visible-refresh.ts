/** Merge invalidations and serialize snapshot reads while the document is visible. */
export function visibleRefresh(
  refresh: () => Promise<void>,
  options: { interval?: () => number; document?: Document; window?: Window } = {},
) {
  const page = options.document ?? document;
  const clock = options.window ?? window;
  let dirty = false;
  let reading = false;
  let disposed = false;
  let failures = 0;
  let timer: number | undefined;
  let slowTimer = false;

  function schedule(delay = 50) {
    if (disposed || reading || timer !== undefined || page.visibilityState !== "visible") return;
    slowTimer = delay > 50;
    timer = clock.setTimeout(() => { timer = undefined; void flush(); }, delay);
  }

  async function flush() {
    if (disposed || reading || page.visibilityState !== "visible" || !dirty) return;
    dirty = false;
    reading = true;
    try {
      await refresh();
      failures = 0;
    } catch {
      failures = Math.min(failures + 1, 5);
      dirty = true;
    } finally {
      reading = false;
      if (failures) schedule(2000 * 2 ** (failures - 1));
      else if (dirty) schedule();
      else if (options.interval) {
        dirty = true;
        schedule(options.interval());
      }
    }
  }

  function invalidate() {
    dirty = true;
    if (slowTimer) { clock.clearTimeout(timer); timer = undefined; }
    schedule();
  }
  function visibility() {
    clock.clearTimeout(timer);
    timer = undefined;
    invalidate();
  }
  page.addEventListener("visibilitychange", visibility);
  clock.addEventListener("focus", invalidate);
  return {
    invalidate,
    dispose() {
      disposed = true;
      clock.clearTimeout(timer);
      page.removeEventListener("visibilitychange", visibility);
      clock.removeEventListener("focus", invalidate);
    },
  };
}
