import assert from "node:assert/strict";
import test from "node:test";
import { watchApiResource } from "../../ui/api.js";

const unreachable = "Cannot reach the server. Retrying automatically.";
const settle = () => new Promise(setImmediate);

function setup(t) {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const document = Object.assign(new EventTarget(), { hidden: false });
  globalThis.document = document;
  const stops = [];
  t.after(() => {
    for (const stop of stops) stop();
    delete globalThis.document;
  });

  const requests = [];
  t.mock.method(globalThis, "fetch", (url, { signal }) => new Promise(resolve => {
    requests.push({
      url,
      signal,
      respond: body => resolve({ ok: true, json: () => Promise.resolve(body) }),
    });
  }));

  let result = { data: null, error: null, loading: true };
  function watch(path) {
    const stop = watchApiResource(path, update => {
      result = typeof update === "function" ? update(result) : update;
    });
    stops.push(stop);
    return stop;
  }

  return {
    document, requests, watch,
    tick: ms => t.mock.timers.tick(ms),
    result: () => result,
  };
}

test("a stalled initial request reports a timeout and recovers on the next poll", async t => {
  const { watch, requests, tick, result } = setup(t);
  watch("alerts/groups");

  tick(19_999);
  assert.equal(result().loading, true);
  assert.equal(requests[0].signal.aborted, false);
  tick(1);
  assert.equal(requests[0].signal.aborted, true);
  assert.deepEqual(result(), { data: null, error: { message: unreachable }, loading: false });

  tick(10_000);
  assert.equal(requests.length, 2);
  requests[1].respond(["fresh"]);
  await settle();
  requests[0].respond(["stale"]);
  await settle();
  assert.deepEqual(result(), { data: ["fresh"], error: null, loading: false });
});

test("the deadline also covers the response body and preserves the previous results", async t => {
  const { watch, requests, tick, result } = setup(t);
  watch("alerts/groups");
  requests[0].respond(["previous"]);
  await settle();

  tick(30_000);
  requests[1].respond(new Promise(() => {}));
  await settle();
  tick(20_000);
  assert.equal(requests[1].signal.aborted, true);
  assert.deepEqual(result(), {
    data: ["previous"], error: { message: unreachable }, loading: false,
  });
});

test("hiding the page and changing views cancel pending requests without errors", async t => {
  const { watch, requests, tick, result, document } = setup(t);
  const stop = watch("alerts/groups");
  document.hidden = true;
  document.dispatchEvent(new Event("visibilitychange"));
  tick(30_000);
  assert.equal(requests[0].signal.aborted, true);
  assert.equal(requests.length, 1);
  assert.equal(result().error, null);

  document.hidden = false;
  document.dispatchEvent(new Event("visibilitychange"));
  assert.equal(requests.length, 2);
  stop();
  watch("status");
  assert.equal(requests[1].signal.aborted, true);
  assert.equal(requests[2].url, "./api/v2/status");

  requests[2].respond({ version: "current" });
  await settle();
  tick(20_000);
  assert.deepEqual(result(), { data: { version: "current" }, error: null, loading: false });
});
