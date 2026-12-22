// Parse only the effective document from /status. Treat scalars as strings
// so team IDs, owner groups and receiver values keep their exact spelling.
export async function teamConfiguration(yaml) {
  const { load, FAILSAFE_SCHEMA } = await import("./vendor/js-yaml.js");
  const config = load(yaml, { schema: FAILSAFE_SCHEMA });
  const result = new Map();
  function add(id, owners, branches) {
    const nodes = [];
    function visit(route) {
      nodes.push({ name: route.name, receivers: Object.entries(route.receivers) });
      route.routes.forEach(visit);
    }
    branches.forEach(visit);
    result.set(id, { owners: owners ?? [], nodes });
  }
  // Team roots supply defaults only. The general fallback is itself a destination.
  add("shared", config.owner_groups, [config.route]);
  for (const [id, team] of Object.entries(config.teams ?? {})) {
    add(id, team.owner_groups, team.routes);
  }
  return result;
}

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
