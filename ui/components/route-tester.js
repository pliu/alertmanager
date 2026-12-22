import { html, useLayoutEffect, useMemo, useRef, useState } from "../vendor/htm-preact.js";
import { requestApi, useApiResource } from "../api.js";
import { routingAddress } from "../routes.js";
import { Icon, RouteFields } from "./controls.js";

function Predictions({ result, team, synthetic }) {
  function nodeLink(match) {
    const owner = match.team ?? "shared";
    const node = owner + "/" + match.node;
    return html`<a href=${routingAddress({ team: team && owner, node, synthetic })}>${node}</a>`;
  }

  return html`
    <h3>Predicted groups <span class="count">${result.groups.length}</span></h3>
    ${result.selectorErrors.length > 0 && html`<section class="selector-errors">
      <h4>Selector errors</h4>
      ${result.selectorErrors.map(error => html`<p>${nodeLink(error)} · ${error.message}</p>`)}
    </section>`}
    ${result.groups.map(group => html`<article key=${group.groupKey}>
      <strong>${nodeLink(group)}</strong>
      <dl class="drawer-fields">
        <dt>Receivers</dt><dd><${RouteFields} values=${group.receivers} empty="None configured" /></dd>
        <dt>Group labels</dt><dd><${RouteFields} values=${group.labels} empty="None" /></dd>
        <dt>Group key</dt><dd><code>${group.groupKey}</code></dd>
      </dl>
    </article>`)}
  `;
}

export function RouteTester({ fingerprint, team, synthetic }) {
  const [offset, setOffset] = useState(0);
  const params = new URLSearchParams({ limit: 100, offset, synthetic });
  if (team) params.set("team", team);
  const { data, error } = useApiResource("alerts?" + params);
  const selected = useApiResource(fingerprint ? "alerts?limit=1&fingerprint=" + encodeURIComponent(fingerprint) : null);
  const alerts = useMemo(() => new Map((data?.items ?? []).map(a => [a.fingerprint, a.labels])), [data]);
  const [draft, setDraft] = useState(null);
  const [result, setResult] = useState({});
  const pending = useRef(null);
  useLayoutEffect(() => () => pending.current?.abort(), []);
  // Capture once. A background refresh must never replace edited labels.
  useLayoutEffect(() => {
    const match = selected.data?.items.find(a => a.fingerprint === fingerprint);
    if (draft === null && match) edit(match.labels);
  }, [selected.data, fingerprint, draft]);

  function edit(labels) {
    pending.current?.abort();
    setResult({});
    setDraft(typeof labels === "string" ? labels : JSON.stringify(labels, null, 2));
  }

  async function run(event) {
    event.preventDefault();
    let labels;
    try {
      labels = JSON.parse(draft ?? "");
    } catch {
      setResult({ error: "Enter a valid JSON object with quoted label names and values." });
      return;
    }
    if (!labels || typeof labels !== "object" || Array.isArray(labels) ||
        Object.values(labels).some(value => typeof value !== "string")) {
      setResult({ error: "Labels must be a JSON object with string values." });
      return;
    }
    pending.current?.abort();
    const controller = new AbortController();
    pending.current = controller;
    setResult({ busy: true });
    const { data, error } = await requestApi("alerts/dry-run", {
      method: "POST", body: [{ labels }], signal: controller.signal,
    });
    if (!controller.signal.aborted) setResult(error ? { error: error.message } : { preview: data[0] });
  }

  return html`<section class="panel route-tester" aria-label="Routing tester">
    <form class="field" onSubmit=${run}>
      <h2>Test routing</h2>
      <p>Preview all teams without sending an alert. This skips suppression, deduplication and delivery.</p>
      <select aria-label="Use existing alert" value="" onChange=${event => {
        edit(alerts.get(event.currentTarget.value));
        event.currentTarget.value = "";
      }}>
        <option value="" disabled>Use existing alert (${alerts.size})</option>
        ${Array.from(alerts, ([id, labels]) => html`<option key=${id} value=${id}>
          ${[labels.alertname, labels.instance, id].filter(Boolean).join(" · ")}
        </option>`)}
      </select>
      ${error && html`<p role="alert" class="error">${error.message}</p>`}
      ${offset > 0 && html`<button type="button" class="text-button" onClick=${() => setOffset(offset - 100)}>Previous alerts</button>`}
      ${data?.nextOffset != null && html`<button type="button" class="text-button" onClick=${() => setOffset(data.nextOffset)}>Next alerts</button>`}
      ${fingerprint && draft === null && !selected.loading && !selected.data?.items.length && html`<p role="status">This alert is no longer visible. Paste labels to test it.</p>`}
      <label for="routing-labels">Labels (JSON)</label>
      <textarea id="routing-labels" spellcheck="false" rows="6" value=${draft ?? ""}
        placeholder=${'{"alertname":"ApiDown","severity":"critical"}'}
        onInput=${event => edit(event.currentTarget.value)} />
      <div class="drawer-actions">
        <button class="button apply" disabled=${result.busy}><${Icon} name="route" size=${16} />
          ${result.busy ? "Testing…" : "Run test"}</button>
        <button class="text-button" type="button" onClick=${() => edit("")}>Clear</button>
      </div>
      ${result.error && html`<p class="error" role="alert">${result.error}</p>`}
    </form>
    <div class="route-predictions" aria-live="polite">
      ${result.preview ? html`<${Predictions} result=${result.preview} team=${team} synthetic=${synthetic} />`
        : html`<p>${result.busy ? "Checking routes…" : "Run a test to see matching nodes, receivers and group keys."}</p>`}
    </div>
  </section>`;
}
