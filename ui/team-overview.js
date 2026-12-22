// The API deduplicates fingerprints across nodes and teams before pagination.
export function teamOverview(teams, stats, silences) {
  const counts = new Map();
  let active = 0;
  for (const silence of silences ?? []) {
    if (silence.status.state !== "active") continue;
    counts.set(silence.team, (counts.get(silence.team) ?? 0) + 1);
    active++;
  }
  return {
    firing: stats?.firing ?? null,
    critical: stats?.critical ?? null,
    silences: silences ? active : null,
    rows: [...teams, "shared"].map(id => {
      const team = stats?.teams?.[id];
      return {
        id, nodes: stats ? new Map(Object.entries(team?.nodes ?? {})) : null,
        firing: stats ? team?.firing ?? 0 : null,
        critical: stats ? team?.critical ?? 0 : null,
        silences: silences ? counts.get(id) ?? 0 : null,
      };
    }),
  };
}
