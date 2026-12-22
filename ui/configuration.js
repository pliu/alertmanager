import { useMemo } from "./vendor/htm-preact.js";

export function teamConfiguration(trees) {
  const result = new Map();
  for (const { team, owners, branches } of trees) {
    const nodes = [];
    function visit(route) {
      nodes.push(route);
      route.routes.forEach(visit);
    }
    branches.forEach(visit);
    result.set(team, { owners: owners ?? [], branches, nodes });
  }
  return result;
}

export function useTeamConfiguration(config) {
  return useMemo(() => {
    if (!config) return {};
    if (!Array.isArray(config.routing)) return { error: true };
    return { data: teamConfiguration(config.routing) };
  }, [config]);
}
