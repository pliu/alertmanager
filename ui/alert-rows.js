import { apiTime } from "./time.js";

function matches(fields, search) {
  return Object.entries(fields).some(([key, value]) => `${key}=${value}`.toLowerCase().includes(search));
}

function groupTitle(group, members) {
  const names = new Set(members.map(alert => alert.labels.alertname).filter(Boolean));
  return group.labels.alertname || group.labels.service || group.labels.cluster ||
    (names.size === 1 && [...names][0]) || Object.values(group.labels)[0] || "All alerts";
}

// Retain each (route, alert) pair. The same fingerprint can be suppressed on
// one team's route and active on another.
export function alertRows(groups, text) {
  const search = text.trim().toLowerCase();
  const grouped = [];
  const unique = new Map();
  const nodes = new Set();
  let critical = 0;
  for (const group of groups) {
    const route = (group.team ?? "shared") + "/" + group.node;
    const matchGroup = !search || route.toLowerCase().includes(search) ||
      matches(group.labels, search) || matches(group.receivers, search);
    const members = matchGroup ? group.alerts : group.alerts.filter(alert =>
      matches(alert.labels, search) || matches(alert.annotations, search) ||
      alert.fingerprint.toLowerCase().includes(search));
    if (!members.length) continue;
    nodes.add(route);
    const row = {
      key: group.groupKey, group, title: groupTitle(group, members),
      levels: new Set(), routes: [], oldest: Infinity,
    };
    for (const alert of members) {
      const started = apiTime(alert.startsAt).timestamp;
      const level = alert.labels.severity;
      const pair = { group, alert };
      row.routes.push(pair);
      if (level) row.levels.add(level);
      row.oldest = Math.min(row.oldest, started);
      if (!unique.has(alert.fingerprint)) {
        if (level?.toLowerCase() === "critical") critical++;
        unique.set(alert.fingerprint, {
          key: alert.fingerprint, title: alert.labels.alertname || alert.fingerprint,
          levels: level ? [level] : [], routes: [], oldest: started,
        });
      }
      unique.get(alert.fingerprint).routes.push(pair);
    }
    grouped.push(row);
  }
  return { grouped, individual: [...unique.values()], critical, nodes: nodes.size };
}
