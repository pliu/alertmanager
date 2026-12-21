import { html } from "../vendor/htm-preact.js";
import { useApiResource } from "../api.js";
import { LocalTime } from "../time.js";

function latency(ms) {
  if (ms == null) return "—";
  return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`;
}

function timing(total, afterFlush) {
  return html`<td>${latency(total)}${afterFlush != null && html`<small>${latency(afterFlush)} after flush</small>`}</td>`;
}

function result(cycle) {
  if (cycle.error) return "Failed";
  if (cycle.resolvedMs != null) return "Verified";
  if (cycle.resolveAt) return "Resolving";
  return cycle.firingMs == null ? "Sending" : "Firing";
}

export function Canary() {
  const { data, loading, error, updatedAt } = useApiResource("canary", { interval: 5000, clearOnNotFound: true });
  const cycles = data?.cycles ?? [];
  const latest = cycles[0];
  const passed = cycles.filter(c => result(c) === "Verified");
  const failed = cycles.filter(c => c.error);
  const last = passed[0];
  const health = error ? "unavailable" : data?.health;
  const title = { healthy: "Healthy", starting: "Checking delivery", failed: "Check failed", unavailable: "Unavailable" };
  return html`
    <div class="page-heading">
      <h1>Canary</h1>
      <a class="button" href="#/alerts?team=canary&synthetic=true">View synthetic alerts</a>
    </div>
    ${loading && html`<p role="status">Checking delivery…</p>`}
    ${error && html`<p class="panel empty" role="alert">${error.status === 404
      ? "The canary service is not configured for this deployment."
      : "Cannot reach the canary. Retrying automatically."}</p>`}
    ${data && html`
      <section class="panel canary-summary" aria-label="Delivery check">
        <div class="canary-line">
          <h2>Alertmanager → Kafka</h2>
          <span role="status" class="canary-state" data-health=${health}>${title[health]}</span>
        </div>
        <p>A synthetic alert fires every ${data.intervalSeconds} seconds and resolves after ${data.resolveAfterSeconds} seconds.
          Each event must reach the verifier within ${data.deadlineSeconds} seconds.</p>
        <p>Totals include Alertmanager’s grouping delay. Time after flush covers publication to Kafka and receipt by the verifier.</p>
        ${data.kafkaError && html`<p class="error">The Kafka consumer is reconnecting.</p>`}
        ${health === "failed" && failed.length > 0 && html`<p class="error">${failed[0].error}</p>`}
        <p class="canary-updated">${error ? "Last known results" : "Updated"} · <${LocalTime} value=${updatedAt} /></p>
      </section>
      <dl class="overview status-overview" aria-label="Recent check results">
        <div class="panel metric"><dt>Last verified</dt><dd>${last
          ? html`<${LocalTime} value=${new Date(Date.parse(last.resolveAt) + last.resolvedMs).toISOString()} />`
          : "No completed checks"}</dd></div>
        <div class="panel metric"><dt>Verified cycles</dt><dd>${passed.length} of ${passed.length + failed.length} completed</dd></div>
        <div class="panel metric"><dt>Latest firing after flush</dt><dd>${latency(latest?.firingAfterFlushMs)}</dd></div>
      </dl>
      <section class="panel canary-history">
        <h2>Recent cycles</h2>
        ${!cycles.length && html`<p class="empty">Waiting for the first check.</p>`}
        ${cycles.length > 0 && html`
          <table>
            <thead><tr><th>Started</th><th>Firing</th><th>Resolved</th><th>Result</th></tr></thead>
            <tbody>
              ${cycles.map(c => html`<tr key=${c.id}>
                <td><${LocalTime} value=${c.startedAt} /></td>
                ${timing(c.firingMs, c.firingAfterFlushMs)}
                ${timing(c.resolvedMs, c.resolvedAfterFlushMs)}
                <td><span class="canary-state" data-health=${c.error ? "failed" : c.resolvedMs != null ? "healthy" : "pending"}>${result(c)}</span>
                  ${c.error && html`<small>${c.error}</small>`}
                  ${c.replays > 0 && html`<small>Kafka replays · ${c.replays}</small>`}</td>
              </tr>`)}
            </tbody>
          </table>
        `}
      </section>
    `}
  `;
}
