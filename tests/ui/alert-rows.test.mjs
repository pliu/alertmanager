import assert from "node:assert/strict";
import test from "node:test";
import { alertRows } from "../../ui/alert-rows.js";

const alert = {
  fingerprint: "abc",
  startsAt: "2026-01-01T00:00:00Z",
  labels: { alertname: "HighLatency", severity: "critical", instance: "api-1" },
  annotations: { summary: "Slow checkout" },
  status: { state: "active" },
};
const payments = {
  team: "payments", node: "main", groupKey: "payments-main", labels: {},
  receivers: { slack: "#pay" }, alerts: [alert],
};
const platform = {
  ...payments, team: "platform", groupKey: "platform-main",
  alerts: [{ ...alert, status: { state: "suppressed", silencedBy: ["silence-1"] } }],
};

test("count a fingerprint once and retain suppression per team and node", () => {
  const rows = alertRows([payments, platform], "");
  assert.equal(rows.grouped.length, 2);
  assert.equal(rows.individual.length, 1);
  assert.equal(rows.critical, 1);
  assert.equal(rows.nodes, 2);
  assert.deepEqual(rows.individual[0].routes.map(({ group, alert }) => [group.team, alert.status]), [
    ["payments", { state: "active" }],
    ["platform", { state: "suppressed", silencedBy: ["silence-1"] }],
  ]);
  const narrowed = alertRows([payments, platform], "PLATFORM/main");
  assert.equal(narrowed.individual[0].routes.length, 1);
  assert.equal(narrowed.individual[0].routes[0].group.team, "platform");
});

test("filter members before deriving group metrics, keeping the full route for receiver matches", () => {
  const second = {
    ...alert, fingerprint: "def", startsAt: "2025-12-31T20:00:00Z",
    labels: { instance: "api-2" }, annotations: {},
  };
  const group = { ...payments, alerts: [alert, second] };
  for (const search of ["SLOW", "instance=api-1", "abc"]) {
    const rows = alertRows([group], search);
    assert.equal(rows.grouped[0].oldest, Date.parse(alert.startsAt));
    assert.equal(rows.individual.length, 1);
    assert.equal(rows.critical, 1);
  }
  assert.equal(alertRows([group], "api-2").critical, 0);
  assert.equal(alertRows([group], "slack=#pay").individual.length, 2);
  assert.deepEqual(alertRows([group], "unknown"), { grouped: [], individual: [], critical: 0, nodes: 0 });
});
