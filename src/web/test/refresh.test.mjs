import assert from "node:assert/strict";
import test from "node:test";
import vm from "node:vm";
import { INDEX_HTML } from "../ui.mjs";

function browser() {
  const requests = [];
  const events = new Map();
  let fallback;
  const script = INDEX_HTML.split("<script>")[1].split("</script>")[0];
  const element = { innerHTML: "", addEventListener() {}, classList: { toggle() {} } };
  const context = vm.createContext({
    document: { querySelector: () => element, addEventListener() {} },
    EventSource: class { addEventListener(event, fn) { events.set(event, fn); } },
    setTimeout(fn) { fallback = fn; return 1; },
    clearTimeout() { fallback = undefined; },
    setInterval() {},
    AbortSignal,
    structuredClone,
    fetch(url) { return new Promise((resolve, reject) => requests.push({ url, resolve, reject })); },
  });
  const evaluate = (source) => vm.runInContext(source, context);
  evaluate(script);
  return {
    evaluate, requests, element,
    emit: (event) => events.get(event)?.(),
    fallback: () => fallback?.(),
    respond: async (index, value) => {
      requests[index].resolve({ ok: true, json: async () => value });
      await tick();
    },
  };
}

const tick = () => new Promise((resolve) => setImmediate(resolve));
const snapshot = (sample) => ({ kernel_connected: true, sample });

test("bursts cannot race a newer overview request; reconnect reads missed changes", async () => {
  const b = browser();
  b.emit("connected");
  b.fallback();
  assert.equal(b.requests.length, 1);
  for (let i = 0; i < 100; i++) b.emit("invalidate");
  assert.equal(b.requests.length, 1);
  await b.respond(0, snapshot("before"));
  assert.equal(b.requests.length, 2);
  await b.respond(1, snapshot("latest"));
  assert.equal(b.evaluate("overview.sample"), "latest");
  b.emit("connected");
  assert.equal(b.requests.length, 3);
  await b.respond(2, snapshot("after disconnect"));
  assert.equal(b.evaluate("overview.sample"), "after disconnect");
});

test("failed overview is explicitly stale; reconnect rechecks a fallback read", async () => {
  const b = browser();
  b.fallback();
  await b.respond(0, snapshot("known"));
  b.emit("connected");
  b.requests[1].reject(new Error("lost connection"));
  await tick();
  assert.match(b.element.innerHTML, /data-view-status="stale"/);
  assert.equal(b.evaluate("overview.sample"), "known");
  b.emit("invalidate");
  await b.respond(2, snapshot("fresh"));
  assert.doesNotMatch(b.element.innerHTML, /data-view-status="stale"/);
  assert.equal(b.evaluate("overview.sample"), "fresh");
});

test("late settings reads do not reset edits or overwrite the observe page", async () => {
  const b = browser();
  b.evaluate('view = "settings";');
  b.emit("connected");
  assert.equal(b.requests[0].url, "/api/settings/groups");
  b.evaluate('dirty = true; draftValues = { sample: "unsaved" };');
  b.emit("invalidate");
  await b.respond(0, { groups: [] });
  assert.equal(b.evaluate("draftValues.sample"), "unsaved");
  assert.equal(b.requests.length, 1);
  b.evaluate('dirty = false;');
  b.emit("invalidate");
  b.evaluate('view = "observe";');
  b.emit("invalidate");
  await b.respond(2, snapshot("current"));
  const html = b.element.innerHTML;
  await b.respond(1, { groups: [] });
  assert.equal(b.element.innerHTML, html);
  assert.equal(b.evaluate("overview.sample"), "current");
});