import { html } from "../vendor/htm-preact.js";
import { useApiResource } from "../api.js";

// JavaScript Date needs a representable second for the calendar and time zone.
export function apiTime(value) {
  const leapSecond = /:60(?=\.\d+Z$)/.test(value);
  const timestamp = Date.parse(leapSecond ? value.replace(":60.", ":59.") : value);
  return { timestamp, leapSecond };
}

export function LocalTime({ value }) {
  const { timestamp, leapSecond } = apiTime(value);
  const time = new Date(timestamp);
  const label = leapSecond
    ? new Intl.DateTimeFormat(undefined, { dateStyle: "short", timeStyle: "medium" })
      .formatToParts(time)
      .map(part => part.type === "second" ? new Intl.NumberFormat().format(60) : part.value)
      .join("")
    : time.toLocaleString();
  return html`<time dateTime=${value} title=${value}>${label}</time>`;
}

function ReloadRejection({ errors, team }) {
  if (!errors) return null;
  return html`
    <section class="panel configuration" role="alert" aria-labelledby="rejection-heading">
      <h2 id="rejection-heading">Reload rejected</h2>
      <p>The previous configuration remains active.</p>
      ${team
        ? html`<p><a href="#/status">View all reload errors</a></p>`
        : errors.map((error,i) => html`<p key=${i} class="error">${error}</p>`)}
    </section>
  `;
}

function TeamReport({ report, team, rejected }) {
  if (!report) return null;
  if (team === "shared") return html`<p>General settings and fallback route</p>`;
  if (team) {
    const retained = report.retained.includes(team);
    return html`
      <p>${retained ? "Using previous version" : "Loaded team"} · ${team}</p>
      ${retained && !rejected && html`<p><a href="#/status">View all reload errors</a></p>`}
    `;
  }
  return html`
    <p>Loaded teams · ${report.applied.join(", ") || "None"}</p>
    ${report.retained.length > 0 && html`<p>Using previous version · ${report.retained.join(", ")}</p>`}
    ${report.skipped.length > 0 && html`<p>Skipped teams · ${report.skipped.join(", ")}</p>`}
    ${report.removed.length > 0 && html`<p>Removed teams · ${report.removed.join(", ")}</p>`}
    ${!rejected && report.errors.map((error,i) => html`<p key=${i} class="error">${error}</p>`)}
  `;
}

export function Status({ team }) {
  const path = team ? `status?${new URLSearchParams({ team })}` : "status";
  const { data, error, loading } = useApiResource(path, { clearOnNotFound: true });
  return html`
    <div class="page-heading"><h1>Status</h1></div>
    <div role="status">${loading && html`<p>Loading status…</p>`}</div>
    <div role="alert">${error && html`<p class="error">${error.message}</p>`}</div>
    ${data && html`
      <section class="status-section" aria-labelledby="instance-heading">
        <h2 id="instance-heading">Server</h2>
        <dl class="overview status-overview">
          <div class="panel metric"><dt>Version</dt><dd><code>${data.versionInfo.version}</code></dd></div>
          <div class="panel metric"><dt>Revision</dt><dd><code>${data.versionInfo.revision}</code></dd></div>
          <div class="panel metric"><dt>Started</dt><dd><${LocalTime} value=${data.uptime} /></dd></div>
        </dl>
      </section>
      <${ReloadRejection} errors=${data.config.rejectedReloadErrors} team=${team} />
      <section class="panel configuration" aria-labelledby="configuration-heading">
        <h2 id="configuration-heading">${error ? "Last known configuration (stale)" : "Active configuration"}</h2>
        <${TeamReport} report=${data.config.teams} team=${team} rejected=${data.config.rejectedReloadErrors} />
        <pre><code>${data.config.original}</code></pre>
      </section>
    `}
  `;
}
