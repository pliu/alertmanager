import { apiTime } from "./time.js";

export function asRow(item) {
  if (!item.routes) return {
    key: item.groupKey, group: item, title: item.title, routes: [], levels: item.levels,
    oldest: apiTime(item.oldest).timestamp,
  };
  const first = item.routes[0].alert;
  return { ...item, title: first.labels.alertname || item.key, oldest: apiTime(first.startsAt).timestamp,
    levels: first.labels.severity ? [first.labels.severity] : [] };
}
