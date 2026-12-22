import { html } from "../vendor/htm-preact.js";
import { useApiResource } from "../api.js";
import { Icon, PageHeading, Empty } from "../components/controls.js";
import { LocalTime } from "../time.js";

const scenarios = {
  heartbeat: ["Basic delivery", "Verify one firing notification and its resolution."],
  grouping: ["Grouping", "A and B must arrive together in one notification, then resolve together."],
  deduplication: ["Deduplication", "Resubmit the same alert at 15 and 30 seconds. Only one firing notification should arrive before resolution."],
  "multi-team": ["Multi-team routing", "Both teams must independently receive the firing alert and its resolution."],
  "partial-resolution": ["Partial resolution", "Resolve A while B stays firing. The final notification should resolve only B."],
};
const titles = { healthy: "Healthy", starting: "Checking", failed: "Failed", unavailable: "Unavailable" };

function latency(ms) {
  if (ms == null) return "—";
  return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`;
}

function members(items) {
  return items?.map(([name, status]) => name === "alert" ? status : `${name} ${status}`).join(", ") ?? "—";
}

function state(cycle) {
  if (cycle.error) return "failed";
  return cycle.checks.every(check => check.receivedAt) ? "healthy" : "starting";
}

function Cycle({ cycle, name }) {
  const result = state(cycle);
  return html`
    <div class="canary-cycle">
      <div class="canary-line">
        <strong><${LocalTime} value=${cycle.startedAt} /></strong>
        <span class="canary-state" data-health=${result}>${result === "healthy" ? "Verified" : titles[result]}</span>
        ${name === "deduplication" && html`<span>${cycle.refreshes} of 2 refreshes</span>`}
        ${cycle.replays > 0 && html`<span>Kafka replays · ${cycle.replays}</span>`}
      </div>
      ${cycle.error && html`<p class="error">${cycle.error}</p>`}
      <div class="canary-history">
        <table aria-label="Expected and received notifications">
          <thead><tr><th>Phase</th><th>Expected</th><th>Received</th><th>Total</th><th>After flush</th></tr></thead>
          <tbody>
            ${cycle.checks.map(check => html`
              <tr>
                <td>${check.phase === "change" ? "Change" : check.phase === "firing" ? "Firing" : "Resolved"}
                  ${name === "multi-team" && html`<small>${check.team}</small>`}</td>
                <td>${members(check.expected)}</td>
                <td>${check.actual ? members(check.actual) : check.sentAt ? cycle.error ? "Missing" : "Waiting" : "—"}</td>
                <td>${latency(check.latencyMs)}</td><td>${latency(check.afterFlushMs)}</td>
              </tr>`)}
          </tbody>
        </table>
      </div>
    </div>
  `;
}

function Scenario({ scenario }) {
  const { name, cycles, health, intervalSeconds, lastSuccess } = scenario;
  const [label, description] = scenarios[name] ?? [name, ""];
  const passed = cycles.filter(c => state(c) === "healthy").length;
  const completed = passed + cycles.filter(c => c.error).length;
  const lastFiring = cycles.find(c => c.checks.some(check => check.phase === "firing" && check.receivedAt));
  const firing = lastFiring?.checks.filter(c => c.phase === "firing" && c.receivedAt) ?? [];
  const slowest = firing.sort((a, b) => b.latencyMs - a.latencyMs)[0];
  return html`
    <details class="panel canary-scenario">
      <summary class="canary-row">
        <span><strong>${label}</strong><small>Every ${intervalSeconds / 60} min</small></span>
        <span class="canary-state" data-health=${health}>${titles[health]}</span>
        <span><small>Last verified</small>${lastSuccess ? html`<${LocalTime} value=${lastSuccess} />` : "—"}</span>
        <span><small>Latest firing</small>${latency(slowest?.latencyMs)}
          ${slowest?.afterFlushMs != null && html`<small>${latency(slowest.afterFlushMs)} after flush</small>`}</span>
        <span><small>Success rate</small>${completed ? `${Math.round(100 * passed / completed)}% (${passed}/${completed})` : "—"}
          <span class="history-strip" aria-label="Recent cycles, newest on the right">
            ${cycles.slice(0, 30).reverse().map(cycle => html`
              <span key=${cycle.id} data-health=${state(cycle)}
                title=${new Date(cycle.startedAt).toLocaleString() + " · " + titles[state(cycle)]}></span>`)}
          </span>
        </span>
      </summary>
      <div class="canary-detail">
        <p>${description}</p>
        ${!cycles.length && html`<p>Waiting for the first check.</p>`}
        ${cycles.length > 0 && html`<${Cycle} cycle=${cycles[0]} name=${name} />`}
        ${cycles.length > 1 && html`<details>
          <summary>Previous cycles (${cycles.length - 1})</summary>
          ${cycles.slice(1).map(c => html`<${Cycle} key=${c.id} cycle=${c} name=${name} />`)}
        </details>`}
      </div>
    </details>
  `;
}

export function Canary() {
  const { data, loading, error, updatedAt, reload } = useApiResource("canary", { interval: 5000, clearOnNotFound: true });
  const health = error ? "unavailable" : data?.health;
  const rows = data?.scenarios ?? [];
  const healthy = rows.filter(s => s.health === "healthy").length;
  return html`
    <${PageHeading} title="Canary" updatedAt=${updatedAt} stale=${error} reload=${reload} loading=${loading}>
      <a class="button" href=${"#/alerts?" + new URLSearchParams({ synthetic: true, filter: 'has(labels.synthetic) && labels.synthetic == "true"' })}><${Icon} name="bell" size=${16} />View synthetic alerts</a>
    </${PageHeading}>
    ${loading && html`<p role="status">Checking delivery…</p>`}
    ${error && html`<div class="panel" role="alert"><${Empty} icon="pulse" title="Canary unavailable"><p>${error.status === 404
      ? "The canary service is not configured for this deployment."
      : "Cannot reach the canary. Retrying automatically."}</p></${Empty}></div>`}
    ${data && html`
      <section class="panel canary-summary" aria-label="Delivery check">
        <div class="canary-line">
          <span class="tile" data-icon="route"><${Icon} name="pulse" size=${22} /></span><h2>Alertmanager → Kafka</h2>
          <span role="status" class="canary-state" data-health=${health}>${titles[health]}</span>
          <span>${healthy} of ${rows.length} scenarios healthy</span>
        </div>
        <p>Each notification must arrive within ${data.deadlineSeconds} seconds. Totals include grouping.
          Time after flush covers publication to Kafka and receipt by the verifier.</p>
        ${data.kafkaError && html`<p class="error">The Kafka consumer is reconnecting.</p>`}
      </section>
      <div class="scenarios-heading"><h2>Scenarios</h2><span>Recent cycles · newest on the right</span></div>
      ${rows.map(s => html`<${Scenario} key=${s.name} scenario=${s} />`)}
    `}
  `;
}
