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
