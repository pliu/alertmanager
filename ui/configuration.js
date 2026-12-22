import { useEffect, useState } from "./vendor/htm-preact.js";

// Parse only the effective document from /status. Treat scalars as strings
// so team IDs, owner groups and receiver values keep their exact spelling.
export async function teamConfiguration(yaml) {
  const { load, FAILSAFE_SCHEMA } = await import("./vendor/js-yaml.js");
  const config = load(yaml, { schema: FAILSAFE_SCHEMA });
  const result = new Map();
  function add(id, owners, branches) {
    const nodes = [];
    function visit(route) {
      nodes.push(route);
      route.routes.forEach(visit);
    }
    branches.forEach(visit);
    result.set(id, { owners: owners ?? [], branches, nodes });
  }
  // Team roots supply defaults only. The general fallback is itself a destination.
  for (const [id, team] of Object.entries(config.teams ?? {})) {
    add(id, team.owner_groups, team.routes);
  }
  if (config.route) add("shared", config.owner_groups, [config.route]);
  return result;
}

export function useTeamConfiguration(yaml) {
  const [details, setDetails] = useState({});
  useEffect(() => {
    let current = true;
    if (yaml) {
      teamConfiguration(yaml).then(
        data => { if (current) setDetails({ yaml, data }); },
        () => { if (current) setDetails({ yaml, error: true }); },
      );
    }
    return () => { current = false; };
  }, [yaml]);
  return details.yaml === yaml ? details : {};
}
