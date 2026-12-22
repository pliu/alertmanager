import { html, useLayoutEffect, useMemo, useState } from "../vendor/htm-preact.js";
import { useAccess } from "../access.js";
import { alertsPath, visibleGroups, useApiResource } from "../api.js";
import { joinConditions, labelCondition, selectorForLabels } from "../selector.js";
import { newSilenceAddress, silenceAddress } from "../routes.js";
import { Icon, TeamMark, PageHeading, Empty, Search } from "../components/controls.js";
import { TeamSelect } from "../components/team-select.js";
import { alertRows } from "../alert-rows.js";
import { LocalTime } from "../time.js";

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

function Alert({ alert, team, onLabel, route }) {
  const { canSilence } = useAccess();
  const { state, silencedBy, inhibitedBy, mutedBy } = alert.status;
  const source = alert.generatorURL;
  const stateLabel = state === "suppressed"
    ? [inhibitedBy.length && "Inhibited", silencedBy.length && "Silenced",
      mutedBy.length && "Time muted"].filter(Boolean).join(" · ") || "Suppressed"
    : state;
  return html`
    <li class="alert">
      ${route && html`<${Route} group=${route} />`}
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

function Route({ group }) {
  return html`<div class="route">
    <${Icon} name="route" size=${16} />
    <strong>${group.team ?? "General fallback"} / ${group.node}</strong>
    ${Object.entries(group.receivers).map(([key, value]) => html`<code key=${key}>${key}=${value}</code>`)}
  </div>`;
}

function Row({ row, open, onToggle, onLabel, updatedAt }) {
  const { canSilence } = useAccess();
  const { title, group, routes, oldest, levels } = row;
  const first = routes[0].alert;
  const unit = group ? "alert" : "route";
  const severity = [...levels];
  const owners = group ? [group.team ?? "shared"] : [...new Set(routes.map(pair => pair.group.team ?? "shared"))];
  const team = owners[0];
  const suppressed = routes.filter(pair => pair.alert.status.state === "suppressed").length;
  const subtitle = group
    ? Object.entries(group.labels).filter(([, value]) => value !== title).map(([k,v]) => k + "=" + v).join(" · ")
    : first.labels.instance || first.annotations.summary || first.fingerprint;
  const elapsed = Date.parse(updatedAt) - oldest;
  return html`
    <li class="result">
      <button type="button" class="result-grid group-toggle" aria-expanded=${open} onClick=${onToggle}>
        <span class="row-name">
          <${Icon} name="right" size=${16} />
          <span><strong>${title}</strong>
            ${subtitle && html`<small>${subtitle}</small>`}
            ${suppressed > 0 && html`<small class="suppressed">${suppressed} suppressed</small>`}
          </span>
        </span>
        <span class="levels">
          ${severity.map(level => html`<span class="state severity" key=${level} data-level=${level.toLowerCase()}>${level}</span>`)}
          ${severity.length === 0 && "—"}
        </span>
        <span class="owner">
          <${TeamMark} team=${team} />${team === "shared" ? "General fallback" : team}
          ${owners.length > 1 && html`<small>+${owners.length - 1}</small>`}
        </span>
        <span class="node">${routes[0].group.node}${!group && routes.length > 1 && " +" + (routes.length - 1)}</span>
        <span class="quantity">${routes.length}<span> ${unit}${routes.length !== 1 && "s"}</span></span>
        <span class="age">${elapsed >= 0 ? age(elapsed) : "—"}</span>
      </button>
      ${open && html`<div class="expanded">
        ${group && html`<div class="group-context">
          <${Route} group=${group} />
          ${canSilence(team) && html`<a class="button button-small" href=${newSilenceAddress({ team, selector: selectorForLabels(group.labels) })}>Silence group</a>`}
          <${Labels} labels=${group.labels} onLabel=${onLabel} />
        </div>`}
        <ul class="group-alerts" aria-label=${group ? "Alerts" : "Matching routes"}>
          ${routes.map(pair => html`<${Alert} key=${group ? pair.alert.fingerprint : pair.group.groupKey}
            alert=${pair.alert} team=${pair.group.team ?? "shared"} onLabel=${onLabel} route=${!group && pair.group} />`)}
        </ul>
      </div>`}
    </li>
  `;
}

function NodePicker({ team, node, onChange }) {
  const path = team ? `routes?${new URLSearchParams({ team })}` : "routes";
  const { data: nodes, error } = useApiResource(path);
  return html`
    <label class="picker node-picker">
      <${Icon} name="route" size=${16} />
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
      </select><${Icon} name="down" size=${14} />
    </label>
  `;
}

export function Alerts({ onApply, ...options }) {
  const { canSilence } = useAccess();
  const { filter, team, node, silenced, inhibited } = options;
  const [draftFilter, setDraftFilter] = useState(filter);
  const [opened, setOpened] = useState(() => new Set());
  const path = alertsPath(options);
  const { data, error, loading, updatedAt, loadedPath, reload } = useApiResource(path);
  // Keep previous results for a CEL error only within the selected node.
  const loadedNode = new URLSearchParams(loadedPath?.split("?")[1]).get("node") ?? "";
  const groups = useMemo(() => loadedNode === node ? visibleGroups(data, options) : null,
    [loadedNode, node, data, silenced, inhibited, options.synthetic]);
  const stale = error || loadedPath !== path;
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
  const [search, setSearch] = useState("");
  const [sort, setSort] = useState("");
  const [limit, setLimit] = useState(100);
  useLayoutEffect(() => setLimit(100), [search, path, options.individual, options.synthetic, sort]);
  const results = useMemo(() => alertRows(groups ?? [], search), [groups, search]);
  const rows = options.individual ? results.individual : results.grouped;
  const sorted = useMemo(() => {
    if (!sort) return rows;
    const compare = {
      age: (a, b) => a.oldest - b.oldest,
      name: (a, b) => a.title.localeCompare(b.title),
      count: (a, b) => b.routes.length - a.routes.length,
    };
    const field = sort.replace("-", "");
    return [...rows].sort((a, b) => sort.startsWith("-") ? compare[field](b,a) : compare[field](a,b));
  }, [rows, sort]);

  function column(field, label) {
    const selected = sort === field || sort === "-" + field;
    const reversed = sort === "-" + field;
    return html`<button type="button" aria-pressed=${selected}
      onClick=${() => setSort(reversed ? "" : selected ? "-" + field : field)}>
      ${label} ${selected ? (reversed !== (field === "name") ? "↑" : "↓") : "↕"}
    </button>`;
  }

  const metrics = [
    ["Alert groups", results.grouped.length, "layers"],
    ["Unique alerts", results.individual.length, "bell"],
    ["Critical alerts", results.critical, "critical"],
    ["Routing nodes", results.nodes, "route"],
  ];
  const filtered = search.trim() || filterCount || node;
  function reset() {
    setSearch("");
    setDraftFilter("");
    onApply({ ...options, node: "", filter: "", silenced: false, inhibited: false });
  }

  return html`
    <${PageHeading} title="Alerts" updatedAt=${groups && updatedAt} stale=${stale} reload=${reload} loading=${loading}>
      ${canSilence(team) && html`<a class="button apply" href=${newSilenceAddress({ team })}><${Icon} name="plus" size=${16} />New silence</a>`}
    </${PageHeading}>
    <dl class="overview alert-totals" aria-label="Filtered alert totals">
      ${metrics.map(([name, value, icon]) => html`
        <div key=${name} class="panel metric">
          <dt><span class="tile" data-icon=${icon}><${Icon} name=${icon} size=${20} /></span>${name}</dt>
          <dd>${groups ? value : "—"}</dd>
        </div>`)}
    </dl>
    <section class="panel results" aria-label="Alerts">
      <div class="panel-heading">
        <div class="tabs" role="group" aria-label="Alert view">
          ${[[false, "Alert groups", "layers"], [true, "Individual alerts", "list"]].map(([individual, label, icon]) => html`
            <button key=${label} type="button" aria-pressed=${options.individual === individual}
              onClick=${() => onApply({ ...options, individual })}>
              <${Icon} name=${icon} size=${16} />${label}
            </button>`)}
        </div>
        <button type="button" class="synthetic-toggle" aria-pressed=${options.synthetic}
          onClick=${() => onApply({ ...options, synthetic: !options.synthetic })}>
          <span aria-hidden="true"></span>${options.synthetic ? "Hide synthetic" : "Show synthetic"}
        </button>
      </div>
      <div class="filter-bar">
        <${Search} value=${search} onChange=${setSearch} placeholder="Search alerts, labels, or routes" />
        <${TeamSelect} />
        <${NodePicker} team=${team} node=${node} onChange=${node => onApply({ ...options, node })} />
        <button type="button" class="button filters-toggle" aria-expanded=${filtersOpen}
          aria-controls="alert-filters" onClick=${() => setFiltersOpen(!filtersOpen)}>
          <${Icon} name="filter" size=${16} />Filters ${filterCount > 0 && html`<span class="count">${filterCount}</span>`}
        </button>
      </div>
      ${filterCount > 0 && !filtersOpen && html`<div class="applied">
        ${filter && html`<code>${filter}</code>`}${silenced && "Including silenced "}${inhibited && "Including inhibited"}
        <button type="button" class="text-button" onClick=${reset}>Clear filters</button>
      </div>`}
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
          ${(filtered || draftFilter) && html`<button type="button" class="text-button" onClick=${reset}>Clear filters</button>`}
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
      <div role="status">
        ${loading && !groups && html`<p class="loading">Loading alerts…</p>`}
        ${!loading && !error && rows.length === 0 && html`
          <${Empty} icon="bell" title=${filtered ? "No matching alerts" : "No alerts to show"}>
            ${filtered ? html`<p>Try another search or change the filters.</p>${!filterCount && !filtersOpen && html`<button type="button" class="text-button" onClick=${reset}>Clear filters</button>`}`
              : html`<p>${team ? "No alerts are visible for this team." : "New alerts will appear here automatically."}</p>`}
          </${Empty}>`}
      </div>
      ${error && !filterError && html`<p role="alert" class="error">${error.message}</p>`}
      ${rows.length > 0 && html`
        <div class="result-grid columns">
          ${column("name", options.individual ? "Alert" : "Group")}
          <span>Severity</span><span>Team</span><span>Routing node</span>
          ${column("count", options.individual ? "Routes" : "Alerts")}
          ${column("age", "Age")}
        </div>
        <ul class="groups" aria-label=${options.individual ? "Individual alerts" : "Alert groups"}>
          ${sorted.slice(0, limit).map(row => html`
            <${Row} key=${row.key} row=${row} updatedAt=${updatedAt} open=${opened.has(row.key)}
              onToggle=${() => toggleGroup(row.key)} onLabel=${addLabel} />
          `)}
        </ul>
        ${sorted.length > limit && html`<div class="more-results">
          Showing ${limit} of ${sorted.length}
          <button class="button button-small" type="button" onClick=${() => setLimit(limit + 100)}>
            Show ${Math.min(100, sorted.length - limit)} more
          </button>
        </div>`}
      `}
    </section>
  `;
}
