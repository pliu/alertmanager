import assert from "node:assert/strict";
import test from "node:test";
import { joinConditions, labelCondition, selectorForGroup, selectorForLabels } from "../../ui/selector.js";

test("uses field access for CEL identifiers and indexing for other names", () => {
  assert.equal(labelCondition("_node2", "db"), 'labels._node2 == "db"');
  for (const name of ["a.b", "2node", "team-name", "équipe", "node\n"]) {
    assert.equal(labelCondition(name, "db"), `labels[${JSON.stringify(name)}] == "db"`);
  }
});

test("indexes CEL keywords and reserved words", () => {
  for (const name of ["in", "true", "false", "null", "const", "let", "namespace", "while"]) {
    assert.equal(labelCondition(name, "db"), `labels["${name}"] == "db"`);
  }
});

test("quotes and escapes special characters in both names and values", () => {
  assert.equal(
    labelCondition('a"\\\nb', '"\\"\r\n\t'),
    String.raw`labels["a\"\\\nb"] == "\"\\\"\r\n\t"`,
  );
});

test("conjoins filters without changing disjunction or conditional precedence", () => {
  const condition = 'labels.node == "n1"';
  assert.equal(joinConditions("", condition), condition);
  assert.equal(joinConditions(" \n ", condition), condition);
  assert.equal(joinConditions("true", condition), `true && ${condition}`);
  assert.equal(joinConditions("true || false", condition), `(true || false) && ${condition}`);
  assert.equal(joinConditions("true ? false : true", condition), `(true ? false : true) && ${condition}`);
  assert.equal(joinConditions("true || false // comment", condition), `(true || false // comment\n) && ${condition}`);
});

test("builds selectors from label sets, including empty sets", () => {
  assert.equal(selectorForLabels({}), "");
  assert.equal(
    selectorForLabels({ team: "db", in: "" }),
    'labels.team == "db" && labels["in"] == ""',
  );
});

test("group silence selectors include absent dimensions and exact label sets", () => {
  const labels = { alertname: "Down" };
  assert.equal(selectorForGroup({ labels, groupBy: ["alertname", "cluster", "constructor"] }),
    'labels.alertname == "Down" && labels.cluster == "" && labels.constructor == ""');
  assert.equal(selectorForGroup({ labels, groupBy: ["..."] }), 'labels.alertname == "Down" && labels.size() == 1');
  assert.equal(selectorForGroup({ labels, groupBy: [] }), "");
  assert.equal(selectorForGroup({ labels }), "");
});
