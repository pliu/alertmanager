import { html, useLayoutEffect, useState } from "../vendor/htm-preact.js";
import { useAccess } from "../access.js";
import { alertsPath, visibleGroups, useApiResource } from "../api.js";
import { joinConditions, labelCondition, selectorForLabels } from "../selector.js";
import { newSilenceAddress, silenceAddress } from "../routes.js";
import { apiTime, LocalTime } from "../time.js";

function Labels({ labels, onLabel }) {
  return html`
    <ul class="labels" aria-label="Labels">
      ${Object.entries(labels).map(([name, value]) => html`
        <li key=${name}>
          <button type="button" class="label"
            onClick=${() => onLabel(name, value)}><span class="label-key">${name}</span>=${value}</button>
        </li>
      `)}
    </ul>
  `;
}

function Alert({ alert, team, onLabel }) {
  const { canSilence } = useAccess();
  const { state, silencedBy, inhibitedBy, mutedBy } = alert.status;
  const source = alert.generatorURL;
  const stateLabel = state === "suppressed"
    ? [inhibitedBy.length && "Inhibited", silencedBy.length && "Silenced",
      mutedBy.length && "Time muted"].filter(Boolean).join(" · ") || "Suppressed"
    : state;
  return html`
    <li class="alert">
      <div class="alert-header">
        <h4>${alert.labels.instance || alert.labels.alertname || alert.fingerprint}</h4>
        <span class="state" data-state=${state}>${stateLabel}</span>
        ${canSilence(team) && html`<a class="button button-small alert-action" href=${newSilenceAddress({ team, selector: selectorForLabels(alert.labels) })}>Silence alert</a>`}
      </div>
      <${Labels} labels=${alert.labels} onLabel=${onLabel} />
      ${Object.keys(alert.annotations).length > 0 && html`
        <dl class="annotations">
          ${Object.entries(alert.annotations).map(([name, value]) => html`
            <dt key=${`name-${name}`}>${name}</dt>
            <dd key=${`value-${name}`}>${value}</dd>
          `)}
        </dl>
      `}
      <dl class="alert-details">
        <dt>Started</dt><dd><${LocalTime} value=${alert.startsAt} /></dd>
        ${source && html`
          <dt>Source</dt><dd>${/^https?:\/\//i.test(source)
            ? html`<a href=${source} rel="noopener noreferrer">${source}</a>`
            : source}</dd>
        `}
        ${silencedBy.length > 0 && html`
          <dt>Silenced by</dt>
          <dd>${silencedBy.map((id, index) => html`
            <span key=${id}>${index > 0 ? ", " : ""}<a href=${silenceAddress(id)}>${id}</a></span>
          `)}</dd>
        `}
        ${inhibitedBy.length > 0 && html`
          <dt>Inhibited by</dt><dd>${inhibitedBy.join(", ")}</dd>
        `}
        ${mutedBy.length > 0 && html`
          <dt>Muted by time interval</dt><dd>${mutedBy.join(", ")}</dd>
        `}
      </dl>
    </li>
  `;
}

function age(milliseconds) {
  const minutes = Math.floor(milliseconds / 60_000);
  if (minutes < 1) return "<1m";
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ${minutes % 60}m`;
  return `${Math.floor(hours / 24)}d ${hours % 24}h`;
}

function Group({ group, open, onToggle, onLabel, updatedAt }) {
  const { canSilence } = useAccess();
  const count = group.alerts.length;
  const names = new Set();
  const severities = new Set();
  let oldest = Infinity;
  let suppressed = 0;
  for (const alert of group.alerts) {
    if (alert.labels.alertname) names.add(alert.labels.alertname);
    if (alert.labels.severity) severities.add(alert.labels.severity);
    if (alert.status.state === "suppressed") suppressed++;
    oldest = Math.min(oldest, apiTime(alert.startsAt).timestamp);
  }
  const title = group.labels.alertname || group.labels.service || group.labels.cluster
    || (names.size === 1 ? [...names][0] : null) || Object.values(group.labels)[0] || "All alerts";
  const elapsed = Date.parse(updatedAt) - oldest;
  return html`
    <li class="panel group">
      <div class="group-header">
        <div class="group-topline">
          <div>
            <h3>
              <button type="button" class="group-toggle" aria-expanded=${open} onClick=${onToggle}>
                <span class="group-arrow" aria-hidden="true"></span>
                <span>${title}</span>
                <span class="count">${count} ${count === 1 ? "alert" : "alerts"}</span>
                ${[...severities].sort().map(level => html`
                  <span class="state severity" key=${level} data-level=${level.toLowerCase()}>${level}</span>`)}
              </button>
            </h3>
            <p class="group-receiver">${group.team ? `Team ${group.team} · ` : "General fallback · "}Node <span>${group.node}</span>
              ${Object.entries(group.receivers).map(([key, value]) => html`<span key=${key}> · ${key}=${value}</span>`)}
              ${elapsed >= 0 && ` · Oldest ${age(elapsed)}`}
              ${suppressed > 0 && ` · ${suppressed} suppressed`}
            </p>
          </div>
          ${canSilence(group.team ?? "shared") && html`<a class="button button-small" href=${newSilenceAddress({ team: group.team ?? "shared", selector: selectorForLabels(group.labels) })}>Silence group</a>`}
        </div>
        <${Labels} labels=${group.labels} onLabel=${onLabel} />
      </div>
      ${open && html`
        <ul class="group-alerts" aria-label="Alerts">
          ${group.alerts.map(alert => html`
            <${Alert} key=${alert.fingerprint} alert=${alert} team=${group.team ?? "shared"} onLabel=${onLabel} />
          `)}
        </ul>
      `}
    </li>
  `;
}

function NodePicker({ team, node, onChange }) {
  const path = team ? `routes?${new URLSearchParams({ team })}` : "routes";
  const { data: nodes, error } = useApiResource(path);
  return html`
    <label class="node-picker">
      <span>Routing node</span>
      <select id="node" aria-label="Routing node" value=${node}
        onChange=${event => onChange(event.currentTarget.value)}>
        <option value="">All nodes</option>
        ${node && !nodes?.includes(node) && html`
          <option value=${node}>${node}${nodes ? " (unavailable)" : ""}</option>
        `}
        ${nodes?.map(id => html`
          <option key=${id} value=${id}>${team ? id.slice(id.indexOf("/") + 1) : id}</option>
        `)}
        ${error && html`<option disabled>Could not refresh nodes</option>`}
      </select>
    </label>
  `;
}

export function Alerts({ onApply, ...options }) {
  const { canSilence } = useAccess();
  const { filter, team, node, silenced, inhibited } = options;
  const [draftFilter, setDraftFilter] = useState(filter);
  const [opened, setOpened] = useState(() => new Set());
  const path = alertsPath(options);
  const { data, error, loading, updatedAt, loadedPath } = useApiResource(path);
  // Keep previous results for a CEL error only within the selected node.
  const loadedNode = new URLSearchParams(loadedPath?.split("?")[1]).get("node") ?? "";
  const groups = loadedNode === node ? visibleGroups(data, options) : null;
  const stale = groups && (error || loadedPath !== path);
  const filterCount = [filter, silenced, inhibited].filter(Boolean).length;
  const [filtersOpen, setFiltersOpen] = useState(false);

  useLayoutEffect(() => setDraftFilter(filter), [filter]);

  function apply(event) {
    event.preventDefault();
    onApply({ ...options, filter: draftFilter });
  }

  function addLabel(name, value) {
    const nextFilter = joinConditions(draftFilter, labelCondition(name, value));
    setDraftFilter(nextFilter);
    onApply({ ...options, filter: nextFilter });
  }

  function toggleGroup(key) {
    setOpened(previous => {
      const next = new Set(previous);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  }

  const filterError = error?.status === 400 && error.message.startsWith("filter:");
  useLayoutEffect(() => {
    if (filterError) setFiltersOpen(true);
  }, [filterError]);
  const uniqueAlerts = new Set();
  const nodes = new Set();
  for (const group of groups ?? []) {
    nodes.add(`${group.team ?? "shared"}/${group.node}`);
    for (const alert of group.alerts) uniqueAlerts.add(alert.fingerprint);
  }

  return html`
    <div class="page-heading">
      <h1>Alerts</h1>
      ${canSilence(team) && html`<a class="button apply" href=${newSilenceAddress({ team })}>New silence</a>`}
    </div>
    ${groups && updatedAt && html`
      <p class="freshness" data-stale=${String(Boolean(stale))} role="status">
        ${stale ? "Showing previous results. Last updated " : "Updated "}
        <${LocalTime} value=${updatedAt} />
      </p>
    `}
    ${groups && html`
      <dl class="overview alert-totals" aria-label="Filtered alert totals">
        <div class="panel metric"><dt>Alert groups</dt><dd>${groups.length}</dd></div>
        <div class="panel metric"><dt>Unique alerts</dt><dd>${uniqueAlerts.size}</dd></div>
        <div class="panel metric"><dt>Routing nodes</dt><dd>${nodes.size}</dd></div>
      </dl>
    `}
    <div class="panel filter-panel">
      <div class="filter-bar">
        <${NodePicker} team=${team} node=${node} onChange=${node => onApply({ ...options, node })} />
        <button type="button" class="button button-small synthetic-toggle" aria-pressed=${options.synthetic}
          onClick=${() => onApply({ ...options, synthetic: !options.synthetic })}>
          ${options.synthetic ? "Hide synthetic" : "Show synthetic"}
        </button>
        <button type="button" class="filters-toggle" aria-expanded=${filtersOpen}
          aria-controls="alert-filters" onClick=${() => setFiltersOpen(!filtersOpen)}>
          <span class="group-arrow" aria-hidden="true"></span>
          Filters ${filterCount > 0 && html`<span class="count">${filterCount} applied</span>`}
        </button>
      </div>
      <form id="alert-filters" hidden=${!filtersOpen} class="filters" autocomplete="off" onSubmit=${apply}>
        <div class="field">
          <label for="filter">CEL filter</label>
          <textarea id="filter" rows="2" spellcheck=${false} value=${draftFilter}
            placeholder='labels.severity == "critical"'
            aria-invalid=${filterError ? "true" : null} aria-describedby=${filterError ? "filter-error" : null}
            onInput=${event => setDraftFilter(event.currentTarget.value)}
            onKeyDown=${event => {
              if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
                event.preventDefault();
                event.currentTarget.form.requestSubmit();
              }
            }}></textarea>
          <div id="filter-error" role="alert">${filterError && html`<p class="error">${error.message}</p>`}</div>
        </div>
        <div class="filter-actions">
          <label class="checkbox">
            <input type="checkbox" checked=${silenced}
              onChange=${event => onApply({ ...options, silenced: event.currentTarget.checked })} />
            Show silenced
          </label>
          <label class="checkbox">
            <input type="checkbox" checked=${inhibited}
              onChange=${event => onApply({ ...options, inhibited: event.currentTarget.checked })} />
            Show inhibited
          </label>
          <button type="submit" class="button apply">Apply filters</button>
        </div>
      </form>
    </div>
    <div class="feedback" role="status">
      ${loading && html`<p>Loading alerts…</p>`}
      ${!loading && !error && groups?.length === 0 && html`<p class="panel empty">No alerts match the current filters.</p>`}
    </div>
    <div role="alert">
      ${error && !filterError && html`<p class="error">${error.message}</p>`}
    </div>
    ${groups?.length > 0 && html`
      <section aria-labelledby="group-heading" class="group-section">
        <h2 id="group-heading">Alert groups</h2>
        <ul class="groups">
          ${groups.map(group => html`
            <${Group} key=${group.groupKey} group=${group} updatedAt=${updatedAt} open=${opened.has(group.groupKey)}
              onToggle=${() => toggleGroup(group.groupKey)} onLabel=${addLabel} />
          `)}
        </ul>
      </section>
    `}
  `;
}
