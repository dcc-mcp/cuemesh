import test from "node:test";
import assert from "node:assert/strict";
import { visibleRefresh } from "../src/visible-refresh.ts";
import { watchSession } from "../src/api.ts";

class Page extends EventTarget {
  visibilityState = "visible";
  show(state) { this.visibilityState = state; this.dispatchEvent(new Event("visibilitychange")); }
}
class Clock extends EventTarget {
  now = 0; next = 0; timers = new Map();
  setTimeout(fn, delay) { const id = ++this.next; this.timers.set(id, { fn, at: this.now + delay }); return id; }
  clearTimeout(id) { this.timers.delete(id); }
  async tick(delay) {
    this.now += delay;
    for (const [id, task] of [...this.timers]) {
      if (task.at <= this.now) { this.timers.delete(id); task.fn(); }
    }
    for (let i = 0; i < 8; i++) await Promise.resolve();
  }
}

test("hidden invalidations, focus and visibility changes merge into one refresh", async () => {
  const document = new Page(), window = new Clock();
  document.show("hidden");
  let reads = 0;
  const refresh = visibleRefresh(async () => { reads++; }, { document, window });
  for (let i = 0; i < 100; i++) refresh.invalidate();
  await window.tick(60000);
  assert.equal(reads, 0);
  assert.equal(window.timers.size, 0);
  document.show("visible");
  window.dispatchEvent(new Event("focus"));
  await window.tick(50);
  assert.equal(reads, 1);
  refresh.dispose();
});

test("periodic reads stop while hidden and resume once; focus bypasses a slow poll", async () => {
  const document = new Page(), window = new Clock();
  let reads = 0;
  const refresh = visibleRefresh(async () => { reads++; }, { document, window, interval: () => 15000 });
  refresh.invalidate(); await window.tick(50);
  window.dispatchEvent(new Event("focus")); await window.tick(50);
  assert.equal(reads, 2);
  document.show("hidden"); await window.tick(90000);
  assert.equal(reads, 2);
  assert.equal(window.timers.size, 0);
  document.show("visible"); await window.tick(50);
  assert.equal(reads, 3);
  refresh.dispose(); await window.tick(90000);
  assert.equal(reads, 3);
});

test("invalidations during an in-flight read wait for visibility without overlap", async () => {
  const document = new Page(), window = new Clock();
  let finish, reads = 0;
  const refresh = visibleRefresh(async () => { reads++; await new Promise((resolve) => { finish = resolve; }); }, { document, window });
  refresh.invalidate(); await window.tick(50);
  for (let i = 0; i < 100; i++) refresh.invalidate();
  document.show("hidden"); finish(); await window.tick(10000);
  assert.equal(reads, 1);
  document.show("visible"); await window.tick(50);
  assert.equal(reads, 2);
  refresh.dispose(); finish(); await window.tick(50000);
  assert.equal(window.timers.size, 0);
});

test("failed refreshes back off and disposal cancels retry", async () => {
  const document = new Page(), window = new Clock();
  let reads = 0;
  const refresh = visibleRefresh(async () => { reads++; throw Error("offline"); }, { document, window });
  refresh.invalidate(); await window.tick(50);
  await window.tick(1999); assert.equal(reads, 1);
  await window.tick(1); assert.equal(reads, 2);
  await window.tick(3999); assert.equal(reads, 2);
  refresh.dispose(); await window.tick(10000); assert.equal(reads, 2);
});

test("session event payloads become message deltas; malformed data requests a snapshot", () => {
  let stream;
  globalThis.EventSource = class extends EventTarget {
    constructor(url) { super(); this.url = url; stream = this; }
    close() { this.closed = true; }
  };
  const changes = [], pacing = [];
  const close = watchSession("session", 12, (message) => changes.push(message), (ms) => pacing.push(ms));
  const emit = (type, data) => stream.dispatchEvent(new MessageEvent(type, { data }));
  const message = { id: "message", session_id: "session", role: "user", content: "hello", created_at: "now" };
  emit("message.created", JSON.stringify({ message }));
  emit("message.created", "invalid");
  emit("message.created", JSON.stringify({ message: { ...message, session_id: "other" } }));
  emit("session.imported", "{}");
  emit("live.config", JSON.stringify({ keepalive_ms: 30000 }));
  assert.deepEqual(changes, [message, undefined, undefined, undefined]);
  assert.deepEqual(pacing, [30000]);
  close(); assert.equal(stream.closed, true);
  delete globalThis.EventSource;
});
