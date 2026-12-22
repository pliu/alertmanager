import { html } from "../vendor/htm-preact.js";

// Consistent 24-unit line icons, embedded with the rest of the UI.
const paths = {
  close: "M6 6l12 12M6 18L18 6",
  copy: "M9 9h12v12H9zM5 15H3V3h12v2",
  link: "M10 13a5 5 0 0 0 7 0l3-3a5 5 0 0 0-7-7l-2 2M14 11a5 5 0 0 0-7 0l-3 3a5 5 0 0 0 7 7l2-2",
  external: "M14 3h7v7M21 3L10 14M10 5H4v15h15v-6",
  left: "M15 5l-7 7 7 7",
  pulse: "M2 12h5l3-9 4 18 3-9h5",
  bell: "M5 10a7 7 0 0 1 14 0c0 5 2 5 2 7H3c0-2 2-2 2-7M10 20a2.3 2.3 0 0 0 4 0",
  quiet: "M3 3l18 18M9 4a7 7 0 0 1 10 6v3M5.5 8C5 14 3 15 3 17h14M10 20a2.3 2.3 0 0 0 4 0",
  server: "M3 4h18v6H3zM3 14h18v6H3zM7 7h1M7 17h1",
  teams: "M15 21v-2a5 5 0 0 0-5-5H7a5 5 0 0 0-5 5v2M12 7.5a3.5 3.5 0 1 1-7 0 3.5 3.5 0 1 1 7 0M16 4a3.5 3.5 0 0 1 0 7M17 14a5 5 0 0 1 5 5v2",
  route: "M8 5a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0M21 5a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0M8 19a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0M5.5 7.5v9M18.5 7.5Q18 15 6 15",
  layers: "M2 7l10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5",
  list: "M8 6h13M8 12h13M8 18h13M3 6h.6M3 12h.6M3 18h.6",
  critical: "M10.3 4a2 2 0 0 1 3.4 0l8.2 14a2 2 0 0 1-1.7 3H3.8a2 2 0 0 1-1.7-3zM12 9v4m0 3.5v.1",
  refresh: "M20 10a8 8 0 0 0-14-4l-3 4m0-6v6h6M4 14a8 8 0 0 0 14 4l3-4m0 6v-6h-6",
  plus: "M5 12h14M12 5v14",
  search: "M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0M15 15l6 6",
  filter: "M3 7h3m5 0h10M3 17h10m5 0h3M11 7a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0M18 17a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0",
  right: "M9 5l7 7-7 7",
  down: "M6 9l6 6 6-6",
  moon: "M20.7 14A9 9 0 0 1 10 3a9 9 0 1 0 10.7 11z",
  sun: "M17 12a5 5 0 1 1-10 0 5 5 0 1 1 10 0M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1 1m12 12 1 1M5 19l1-1M18 6l1-1",
  login: "M14 3h6v18h-6M3 12h12m-5-5 5 5-5 5",
};

export function Icon({ name, size = 18 }) {
  return html`<svg aria-hidden="true" width=${size} height=${size} viewBox="0 0 24 24"
    fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
    <path d=${paths[name]} />
  </svg>`;
}

export function TeamMark({ team }) {
  if (team === "shared") return html`<${Icon} name="route" />`;
  const index = Array.from(team).reduce((hash, c) => hash + c.codePointAt(0), 0);
  return html`<span class="team-mark" data-tone=${index % 5} aria-hidden="true">${Array.from(team)[0]}</span>`;
}

export function PageHeading({ title, updatedAt, stale, reload, loading, children }) {
  return html`<div class="page-heading">
    <h1>${title}</h1>
    ${updatedAt && html`<span role="status" class="freshness" data-stale=${String(Boolean(stale))}>
      ${stale ? "Last successful update " : "Updated "}
      <time dateTime=${updatedAt} title=${new Date(updatedAt).toLocaleString()}>${new Date(updatedAt).toLocaleTimeString()}</time>
    </span>`}
    ${reload && html`<button type="button" class="button refresh" aria-label="Refresh" title="Refresh"
      disabled=${loading} onClick=${reload}><${Icon} name="refresh" size=${16} /></button>`}
    ${children}
  </div>`;
}

export function Search({ value, onChange, placeholder }) {
  return html`<label class="search">
    <${Icon} name="search" />
    <input type="search" aria-label=${placeholder} placeholder=${placeholder}
      value=${value} onInput=${event => onChange(event.currentTarget.value)} />
  </label>`;
}

export function Empty({ icon, title, children }) {
  return html`<div class="empty">
    <div class="empty-icon"><${Icon} name=${icon} size=${28} /></div>
    <h2>${title}</h2>${children}
  </div>`;
}

export function Metrics({ label, items, loading }) {
  return html`<dl class="overview alert-totals" aria-label=${label}>
    ${items.map(([name, value, icon]) => html`
      <div key=${name} class="panel metric">
        <dt><span class="tile" data-icon=${icon}><${Icon} name=${icon} size=${20} /></span>${name}</dt>
        <dd>${loading ? "—" : value ?? "—"}</dd>
      </div>`)}
  </dl>`;
}

export function SyntheticToggle({ enabled, onToggle }) {
  return html`<button type="button" class="synthetic-toggle" aria-pressed=${enabled} onClick=${onToggle}>
    <span aria-hidden="true"></span>${enabled ? "Hide synthetic" : "Show synthetic"}
  </button>`;
}

export function RouteFields({ values, empty }) {
  const entries = Object.entries(values);
  if (!entries.length) return empty;
  return html`<div class="route">${entries.map(([key, value]) =>
    html`<code key=${key}>${key}=${value}</code>`)}</div>`;
}
