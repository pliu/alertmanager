import { html, useLayoutEffect, useMemo, useState } from "../vendor/htm-preact.js";
import { useAccess } from "../access.js";
import { alertsPath, visibleGroups, useApiResource } from "../api.js";
import { joinConditions, labelCondition, selectorForLabels } from "../selector.js";
import { age, AlertState, Labels, Suppression } from "../components/alert-details.js";
import { AlertDrawer } from "../components/alert-drawer.js";
import { newSilenceAddress } from "../routes.js";
import { Icon, TeamMark, PageHeading, Empty, Search, Metrics, SyntheticToggle } from "../components/controls.js";
import { TeamSelect } from "../components/team-select.js";
import { alertRows } from "../alert-rows.js";
import { LocalTime } from "../time.js";

function Alert({ alert, team, onLabel, onInspect }) {
  const { canSilence } = useAccess();
  const source = alert.generatorURL;
  return html`
    <li class="alert">
      <div class="alert-header">
        <h4><button class="inspect-member" type="button" aria-haspopup="dialog" onClick=${() => onInspect(alert.fingerprint)}>
          ${alert.labels.instance || alert.labels.alertname || alert.fingerprint}<${Icon} name="right" size=${15} />
        </button></h4>
        <${AlertState} alert=${alert} />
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
        <${Suppression} alert=${alert} />
      </dl>
    </li>
  `;
}

function Route({ group }) {
  return html`<div class="route">
    <${Icon} name="route" size=${16} />
    <strong>${group.team ?? "General fallback"} / ${group.node}</strong>
    ${Object.entries(group.receivers).map(([key, value]) => html`<code key=${key}>${key}=${value}</code>`)}
  </div>`;
}

function Row({ row, open, onToggle, onLabel, onInspect, updatedAt }) {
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
      <button type="button" class="result-grid group-toggle" aria-expanded=${group ? open : null}
        aria-haspopup=${group ? null : "dialog"} onClick=${group ? onToggle : () => onInspect(first.fingerprint)}>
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
      ${group && open && html`<div class="expanded">
        <div class="group-context">
          <${Route} group=${group} />
          ${canSilence(team) && html`<a class="button button-small" href=${newSilenceAddress({ team, selector: selectorForLabels(group.labels) })}>Silence group</a>`}
          <${Labels} labels=${group.labels} onLabel=${onLabel} />
        </div>
        <ul class="group-alerts" aria-label="Alerts">
          ${routes.map(({ alert }) => html`<${Alert} key=${alert.fingerprint}
            alert=${alert} team=${team} onLabel=${onLabel} onInspect=${onInspect} />`)}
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

export function Alerts({ onApply, onInspect, fingerprint, groupKey, receiverKey, ...options }) {
  const { canSilence } = useAccess();
  const { filter, team, node, silenced, inhibited } = options;
  const [draftFilter, setDraftFilter] = useState(filter);
  const [opened, setOpened] = useState(() => new Set(groupKey ? [groupKey] : []));
  const path = alertsPath(options);
  const { data, error, loading, updatedAt, loadedPath, reload } = useApiResource(path);
  // Keep previous results for a CEL error only within the selected node.
  const loadedNode = new URLSearchParams(loadedPath?.split("?")[1]).get("node") ?? "";
  const groups = useMemo(() => {
    if (loadedNode !== node) return null;
    let scoped = data;
    if (groupKey) scoped = scoped?.filter(group => group.groupKey === groupKey);
    if (receiverKey) scoped = scoped?.filter(group => Object.hasOwn(group.receivers, receiverKey));
    return visibleGroups(scoped, options);
  }, [loadedNode, node, data, groupKey, receiverKey, silenced, inhibited, options.synthetic]);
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

  const alerts = useMemo(() => {
    if (!fingerprint || options.individual) return sorted;
    const byId = new Map(results.individual.map(row => [row.key, row]));
    const ids = new Set();
    for (const row of sorted) {
      for (const { alert } of row.routes) ids.add(alert.fingerprint);
    }
    return Array.from(ids, id => byId.get(id));
  }, [Boolean(fingerprint), options.individual, sorted, results]);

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
  const filtered = search.trim() || filterCount || node || receiverKey;
  function reset() {
    setSearch("");
    setDraftFilter("");
    onApply({ ...options, node: "", groupKey: "", receiverKey: "", filter: "", silenced: false, inhibited: false });
  }

  return html`
    <${PageHeading} title="Alerts" updatedAt=${groups && updatedAt} stale=${stale} reload=${reload} loading=${loading}>
      ${canSilence(team) && html`<a class="button apply" href=${newSilenceAddress({ team })}><${Icon} name="plus" size=${16} />New silence</a>`}
    </${PageHeading}>
    <${Metrics} label="Filtered alert totals" items=${metrics} loading=${!groups} />
    <section class="panel results" aria-label="Alerts">
      <div class="panel-heading">
        <div class="tabs" role="group" aria-label="Alert view">
          ${[[false, "Alert groups", "layers"], [true, "Individual alerts", "list"]].map(([individual, label, icon]) => html`
            <button key=${label} type="button" aria-pressed=${options.individual === individual}
              onClick=${() => onApply({ ...options, individual })}>
              <${Icon} name=${icon} size=${16} />${label}
            </button>`)}
        </div>
        <${SyntheticToggle} enabled=${options.synthetic} onToggle=${() => onApply({ ...options, synthetic: !options.synthetic })} />
      </div>
      <div class="filter-bar">
        <${Search} value=${search} onChange=${setSearch} placeholder="Search alerts, labels, or routes" />
        <${TeamSelect} />
        <${NodePicker} team=${team} node=${node} onChange=${node => onApply({ ...options, node, groupKey: "" })} />
        <button type="button" class="button filters-toggle" aria-expanded=${filtersOpen}
          aria-controls="alert-filters" onClick=${() => setFiltersOpen(!filtersOpen)}>
          <${Icon} name="filter" size=${16} />Filters ${filterCount > 0 && html`<span class="count">${filterCount}</span>`}
        </button>
      </div>
      ${receiverKey && html`<div class="applied">Receiver <code>${receiverKey}</code>
        <button type="button" class="text-button" onClick=${() => onApply({ ...options, receiverKey: "" })}>All receivers</button>
      </div>`}
      ${groupKey && html`<div class="applied">Selected group <code>${groupKey}</code>
        <button type="button" class="text-button" onClick=${() => onApply({ ...options, groupKey: "" })}>All groups on this node</button>
      </div>`}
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
              onToggle=${() => toggleGroup(row.key)} onLabel=${addLabel} onInspect=${onInspect} />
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
    ${fingerprint && html`<${AlertDrawer} fingerprint=${fingerprint} alerts=${alerts}
      onInspect=${onInspect} onLabel=${addLabel} loading=${loading} stale=${stale} updatedAt=${updatedAt}
      scoped=${Boolean(team || node || groupKey || receiverKey || filter || search.trim() || !silenced || !inhibited)} />`}
  `;
}
