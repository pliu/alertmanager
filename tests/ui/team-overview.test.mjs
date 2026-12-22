import assert from "node:assert/strict";
import test from "node:test";
import { teamConfiguration } from "../../ui/configuration.js";
import { teamOverview } from "../../ui/team-overview.js";

const ids = ["payments", "platform", "idle"];
const alert = { fingerprint: "a", labels: { severity: "Critical" } };
const canary = { fingerprint: "b", labels: { synthetic: "true", severity: "critical" } };
const groups = [
  { team: "payments", node: "checkout", alerts: [alert, canary] },
  { team: "payments", node: "urgent", alerts: [alert] },
  { team: "platform", node: "api", alerts: [{ ...alert, status: { state: "suppressed" } }] },
  { node: "fallback", alerts: [{ fingerprint: "c", labels: {} }] },
];
const silences = [
  { team: "payments", status: { state: "pending" } },
  { team: "platform", status: { state: "active" } },
  { team: "platform", status: { state: "expired" } },
  { team: "shared", status: { state: "active" } },
];

test("team counts deduplicate across nodes and global totals deduplicate across teams", () => {
  const totals = teamOverview(ids, groups, silences, false);
  assert.deepEqual([totals.firing, totals.critical, totals.silences], [2, 1, 2]);
  assert.deepEqual(totals.rows.map(r => [r.id, r.firing, r.critical, r.silences]), [
    ["payments", 1, 1, 0],
    ["platform", 1, 1, 1],
    ["idle", 0, 0, 0],
    ["shared", 1, 0, 1],
  ]);
  assert.deepEqual([...totals.rows[0].nodes], [["checkout", 1], ["urgent", 1]]);
  const synthetic = teamOverview(ids, groups, silences, true);
  assert.deepEqual([synthetic.firing, synthetic.critical, synthetic.rows[0].nodes.get("checkout")], [3, 2, 2]);
});

test("missing collections remain unknown while other counts are available", () => {
  const partial = teamOverview(ids, null, silences, false);
  assert.equal(partial.firing, null);
  assert.equal(partial.rows[0].critical, null);
  assert.equal(partial.rows[1].silences, 1);
  assert.equal(teamOverview(ids, [], null, false).rows[0].silences, null);
  assert.deepEqual(teamOverview([], [], [], false).rows.map(row => row.id), ["shared"]);
});

test("effective configuration exposes owner groups and idle destinations, excluding team roots", async () => {
  const config = await teamConfiguration(`
owner_groups: [oncall]
route: {name: default, receivers: {slack: '#fallback'}, routes: []}
teams:
  payments:
    owner_groups: [003, "pay: ops"]
    name: root
    routes:
      - name: checkout
        receivers: {pagerduty: 'payments'}
        routes:
          - {name: idle, receivers: {}, routes: []}
  platform: {name: defaults, routes: []}
`);
  assert.deepEqual(config.get("shared").owners, ["oncall"]);
  assert.equal(config.get("shared").nodes[0].name, "default");
  const { owners, nodes, branches } = config.get("payments");
  assert.deepEqual(owners, ["003", "pay: ops"]);
  assert.deepEqual(nodes.map(node => node.name), ["checkout", "idle"]);
  assert.deepEqual(nodes[0].receivers, { pagerduty: "payments" });
  assert.deepEqual(branches, [nodes[0]]);
  assert.equal(branches[0].routes[0], nodes[1]);
  assert.deepEqual(config.get("platform").nodes, []);
  await assert.rejects(teamConfiguration("teams: ["));
});

test("scoped trees preserve effective settings without adding a fallback", async () => {
  const config = await teamConfiguration(`
teams:
  payments:
    name: defaults
    routes:
      - name: checkout
        selector: 'labels.service == "pay"'
        continue: false
        group_by: ['...']
        group_wait: 3s
        receivers: {channel: '007'}
        routes: []
`);
  assert.deepEqual([...config.keys()], ["payments"]);
  const [node] = config.get("payments").branches;
  assert.equal(node.continue, "false");
  assert.deepEqual(node.group_by, ["..."]);
  assert.equal(node.receivers.channel, "007");
  assert.equal(node.selector, 'labels.service == "pay"');
  assert.equal(node.group_wait, "3s");
});
