export function newSilenceAddress({ team, selector, comment }) {
  const query = new URLSearchParams();
  if (team) query.set("team", team);
  if (selector) query.set("selector", selector);
  if (comment) query.set("comment", comment);
  return query.size ? `#/silences/new?${query}` : "#/silences/new";
}

export function silenceAddress(id) {
  return `#/silences/${encodeURIComponent(id)}`;
}

export function groupAddress(group, synthetic) {
  const team = group.team ?? "shared";
  const query = new URLSearchParams({
    team, node: team + "/" + group.node, group: group.groupKey,
    silenced: true, inhibited: true,
  });
  if (synthetic) query.set("synthetic", "true");
  return "#/alerts?" + query;
}

export function routingAddress({ team, node, synthetic, fingerprint }) {
  const query = new URLSearchParams();
  if (team) query.set("team", team);
  if (node) query.set("node", node);
  if (synthetic) query.set("synthetic", "true");
  if (fingerprint) query.set("alert", fingerprint);
  return "#/routing" + (query.size ? "?" + query : "");
}
