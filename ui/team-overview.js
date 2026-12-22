// Count a fingerprint once per team and once globally. Repeated matches on
// different nodes still contribute to each node's individual count.
export function teamOverview(teams, groups, silences, synthetic) {
  const all = new Set();
  const critical = new Set();
  const rows = new Map([...teams, "shared"].map(id => [id, {
    id, firing: new Set(), critical: new Set(), silences: 0, nodes: new Map(),
  }]));
  for (const group of groups ?? []) {
    const row = rows.get(group.team ?? "shared");
    if (!row) continue;
    for (const { labels, fingerprint } of group.alerts) {
      if (!synthetic && labels.synthetic === "true") continue;
      all.add(fingerprint);
      row.firing.add(fingerprint);
      if (labels.severity?.toLowerCase() === "critical") {
        critical.add(fingerprint);
        row.critical.add(fingerprint);
      }
      row.nodes.set(group.node, (row.nodes.get(group.node) ?? 0) + 1);
    }
  }
  let active = 0;
  for (const silence of silences ?? []) {
    if (silence.status.state !== "active") continue;
    const row = rows.get(silence.team);
    if (row) row.silences++;
    active++;
  }
  return {
    firing: groups ? all.size : null,
    critical: groups ? critical.size : null,
    silences: silences ? active : null,
    rows: Array.from(rows.values(), row => ({
      id: row.id, nodes: groups ? row.nodes : null,
      firing: groups ? row.firing.size : null,
      critical: groups ? row.critical.size : null,
      silences: silences ? row.silences : null,
    })),
  };
}
