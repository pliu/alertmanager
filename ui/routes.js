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

export function groupAddress(group, alert) {
  const team = group.team ?? "shared";
  const query = new URLSearchParams({
    team, node: team + "/" + group.node, group: group.groupKey,
    silenced: true, inhibited: true,
  });
  if (alert.labels.synthetic === "true") query.set("synthetic", "true");
  return "#/alerts?" + query;
}
