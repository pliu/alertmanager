import assert from "node:assert/strict";
import test from "node:test";
import { asRow } from "../../ui/alert-rows.js";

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

test("retain suppression per route on an individual alert", () => {
  const routes = [payments, platform].map(group => ({ group, alert: group.alerts[0] }));
  const row = asRow({ key: alert.fingerprint, routes });
  assert.deepEqual(row.routes.map(({ group, alert }) => [group.team, alert.status]), [
    ["payments", { state: "active" }],
    ["platform", { state: "suppressed", silencedBy: ["silence-1"] }],
  ]);
  assert.equal(row.title, "HighLatency");
  assert.deepEqual(row.levels, ["critical"]);
});

test("collapsed groups render server counts without full member objects", () => {
  const row = asRow({ groupKey: "payments-main", title: "Checkout", oldest: alert.startsAt,
    alertCount: 100000, suppressedCount: 2, levels: ["critical", "warning"], alerts: [] });
  assert.equal(row.key, "payments-main");
  assert.equal(row.title, "Checkout");
  assert.equal(row.group.alertCount, 100000);
  assert.deepEqual(row.levels, ["critical", "warning"]);
  assert.equal(row.oldest, Date.parse(alert.startsAt));
});
