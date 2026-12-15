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

export function Status() {
  const { data, error, loading } = useApiResource("status");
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
      <section class="panel configuration" aria-labelledby="configuration-heading">
        <h2 id="configuration-heading">Configuration</h2>
        ${data.config.teams && html`
          <p>Loaded teams · ${data.config.teams.applied.join(", ") || "None"}</p>
          ${data.config.teams.retained.length > 0 && html`<p>Using previous version · ${data.config.teams.retained.join(", ")}</p>`}
          ${data.config.teams.skipped.length > 0 && html`<p>Skipped teams · ${data.config.teams.skipped.join(", ")}</p>`}
          ${data.config.teams.errors.map((error,i) => html`<p key=${i} class="error">${error}</p>`)}
        `}
        <pre><code>${data.config.original}</code></pre>
      </section>
    `}
  `;
}
