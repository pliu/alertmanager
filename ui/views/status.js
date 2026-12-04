import { html } from "../vendor/htm-preact.js";
import { useApiResource } from "../api.js";

export function LocalTime({ value }) {
  const time = new Date(value);
  return html`<time dateTime=${value} title=${time.toISOString()}>${time.toLocaleString()}</time>`;
}

export function Status() {
  const { data, error, loading } = useApiResource("status");
  return html`
    <h1>Status</h1>
    <div role="status">${loading && html`<p>Loading status…</p>`}</div>
    <div role="alert">${error && html`<p class="error">${error.message}</p>`}</div>
    ${data && html`
      <dl class="panel status-details">
        <dt>Version</dt><dd>${data.versionInfo.version}</dd>
        <dt>Revision</dt><dd>${data.versionInfo.revision}</dd>
        <dt>Started</dt><dd><${LocalTime} value=${data.uptime} /></dd>
      </dl>
      <h2>Configuration</h2>
      <pre class="panel">${data.config.original}</pre>
    `}
  `;
}
