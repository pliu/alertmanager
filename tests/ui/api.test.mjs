import assert from "node:assert/strict";
import test from "node:test";
import { requestApi, saveSilence, pageOffset, alertParams, watchApiResource } from "../../ui/api.js";

const unreachable = "Cannot reach the server. Retrying automatically.";
const settle = () => new Promise(setImmediate);

function setup(t) {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval", "Date"], now: 0 });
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
      respond: (body, status = 200) => resolve({ ok: status === 200, status, json: () => Promise.resolve(body) }),
    });
  }));

  let result = { data: null, error: null, loading: true };
  function watch(path, clearOnNotFound) {
    const stop = watchApiResource(path, update => {
      result = typeof update === "function" ? update(result) : update;
    }, clearOnNotFound);
    stops.push(stop);
    return stop;
  }

  return {
    document, requests, watch,
    tick: ms => t.mock.timers.tick(ms),
    result: () => result,
  };
}

test("team status survives transient errors and clears on removal until recovery", async t => {
  const { watch, requests, tick, result } = setup(t);
  watch("status?team=demo", true);
  requests[0].respond("original");
  await settle();
  tick(30_000);
  requests[1].respond("unavailable", 503);
  await settle();
  assert.equal(result().data, "original");
  tick(30_000);
  requests[2].respond("removed", 404);
  await settle();
  assert.equal(result().error.status, 404);
  assert.equal(result().data, null);
  tick(30_000);
  requests[3].respond("current");
  await settle();
  assert.equal(result().data, "current");
  assert.equal(result().error, null);
});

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
  assert.deepEqual(result(), {
    data: ["fresh"], error: null, loading: false,
    loadedPath: "alerts/groups", updatedAt: new Date(30_000).toISOString(),
  });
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
    loadedPath: "alerts/groups", updatedAt: new Date(0).toISOString(),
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
  assert.deepEqual(result(), {
    data: { version: "current" }, error: null, loading: false,
    loadedPath: "status", updatedAt: new Date(30_000).toISOString(),
  });
});

test("failed filters keep the last successful path and time until recovery", async t => {
  const { watch, requests, tick, result } = setup(t);
  const stop = watch("alerts/groups?filter=true");
  requests[0].respond(["previous"]);
  await settle();
  stop();
  watch("alerts/groups?filter=false");
  tick(20_000);
  assert.equal(result().loadedPath, "alerts/groups?filter=true");
  assert.equal(result().updatedAt, new Date(0).toISOString());
  assert.equal(result().error.message, unreachable);
  tick(10_000);
  requests[2].respond([]);
  await settle();
  assert.deepEqual(result(), {
    data: [], error: null, loading: false,
    loadedPath: "alerts/groups?filter=false", updatedAt: new Date(30_000).toISOString(),
  });
});

test("node selection combines with team, CEL and suppression filters", () => {
  const options = { team: "payments", node: "payments/checkout", filter: "true", silenced: true, inhibited: false };
  const params = alertParams(options);
  assert.deepEqual(Object.fromEntries(params), {
    team: "payments", node: "payments/checkout", filter: "true", silenced: "true", inhibited: "false", either: "true", synthetic: "false",
  });
  const allNodes = alertParams({ ...options, node: "" });
  assert.equal(allNodes.get("team"), "payments");
  assert.equal(allNodes.has("node"), false);
  assert.equal(alertParams({ ...options, team: "" }).has("team"), false);
});

test("suppression checkboxes request either cause before pagination", () => {
  for (const silenced of [true, false]) {
    const params = alertParams({ filter: "", silenced, inhibited: !silenced });
    assert.equal(params.get("either"), "true");
    assert.equal(params.get("silenced"), String(silenced));
    assert.equal(params.get("inhibited"), String(!silenced));
  }
});

test("silence writes reject redirects and require confirmation of the saved ID", async t => {
  const id = "cefe6bb4-199a-4fd9-a4d8-62268b797d88";
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({}));
  assert.ok((await saveSilence({})).error);
  await requestApi("silence/" + id, { method: "DELETE" });
  assert.deepEqual(fetch.mock.calls.map(call => call.arguments[1].redirect), ["error", "error"]);
  fetch.mock.mockImplementation(async () => Response.json({ silenceID: id }));
  assert.ok((await saveSilence({ id: "different" })).error);
  assert.equal((await saveSilence({})).data.silenceID, id);
});

test("synthetic visibility is applied before paging", () => {
  const options = { filter: "", silenced: true, inhibited: true };
  assert.equal(alertParams(options).get("synthetic"), "false");
  assert.equal(alertParams({ ...options, synthetic: true }).get("synthetic"), "true");
});

test("shrunken lists return to the last populated page", () => {
  assert.equal(pageOffset(100, 100, undefined), 100);
  assert.equal(pageOffset(100, 100, 101), 100);
  assert.equal(pageOffset(100, 100, 100), 0);
  assert.equal(pageOffset(200, 50, 89), 50);
  assert.equal(pageOffset(50, 50, 0), 0);
});
