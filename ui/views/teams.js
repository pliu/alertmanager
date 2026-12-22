import { html, useContext, useEffect, useMemo, useState } from "../vendor/htm-preact.js";
import { useAccess } from "../access.js";
import { useApiResource } from "../api.js";
import { teamConfiguration, teamOverview } from "../team-overview.js";
import { TeamScope } from "../components/team-select.js";
import { Empty, Icon, Metrics, PageHeading, Search, SyntheticToggle, TeamMark } from "../components/controls.js";
import { newSilenceAddress } from "../routes.js";

function teamName(id) {
  return id === "shared" ? "General fallback" : id;
}

function alertLink(team, synthetic, extra = {}) {
  const query = new URLSearchParams({ team, silenced: true, inhibited: true, ...extra });
  if (synthetic) query.set("synthetic", "true");
  return "#/alerts?" + query;
}

function ReloadNotice({ config }) {
  const report = config?.teams;
  const rejected = config?.rejectedReloadErrors?.length;
  if (!rejected && !report?.errors.length && !report?.removed.length) return null;
  return html`<div class="panel reload-notice" role="status">
    <strong>${rejected ? "Reload rejected. Previous configuration in use." : "Team configuration changed"}</strong>
    ${[["Retained", report?.retained], ["Skipped", report?.skipped], ["Removed", report?.removed]]
      .map(([label, ids]) => ids?.length > 0 && html`<span>${label} · ${ids.join(", ")}</span>`)}
    <a href="#/status">View reload report</a>
  </div>`;
}

function TeamDetails({ row, info, synthetic, writable }) {
  const team = row.id;
  return html`<div class="team-detail">
    <div class="team-links">
      <h3>Routing nodes</h3>
      <a class="button button-small" href=${alertLink(team, synthetic)}>Alert groups</a>
      <a class="button button-small" href=${"#/status?" + new URLSearchParams({ team })}>Configuration</a>
      ${writable && html`<a class="button button-small" href=${newSilenceAddress({ team })}>
        <${Icon} name="plus" size=${14} />New silence
      </a>`}
    </div>
    ${!info ? html`<p>Routing details unavailable.</p>` : !info.nodes.length
      ? html`<p>No routing nodes configured.</p>`
      : html`<ul class="team-nodes">
          ${info.nodes.map(({ name, receivers }) => html`<li key=${name}>
            <a class="team-node" href=${alertLink(team, synthetic, { node: team + "/" + name })}>
              <${Icon} name="route" size=${15} />${name}
              <span class="count">${row.nodes ? row.nodes.get(name) ?? 0 : "—"}</span>
            </a>
            <div class="team-receivers">
              ${!receivers.length && "No receivers"}
              ${receivers.map(([key, value]) => html`<a key=${key}
                title=${"View all " + key + " groups for " + teamName(team)}
                href=${alertLink(team, synthetic, { receiver: key })}><code>${key}=${value}</code></a>`)}
            </div>
          </li>`)}
        </ul>`}
  </div>`;
}

function TeamRow({ row, info, synthetic, expanded, onToggle, state }) {
  const { known, canSilence } = useAccess();
  const writable = known && canSilence(row.id);
  const name = teamName(row.id);
  const scope = new URLSearchParams({ team: row.id });
  const individual = { view: "individual" };
  const critical = { ...individual, filter: 'has(labels.severity) && labels.severity.matches("(?i)^critical$")' };

  function count(label, value, href) {
    return html`<div class="team-count" data-label=${label}>
      ${value == null ? "—" : html`<a href=${href} aria-label=${name + " · " + value + " " + label}
        class=${label === "Critical" && value ? "critical-count" : ""}>${value}</a>`}
    </div>`;
  }

  return html`<li class="team-entry">
    <div class="team-grid">
      <button type="button" class="team-toggle" aria-expanded=${expanded} onClick=${onToggle}>
        <${Icon} name="right" size=${16} /><${TeamMark} team=${row.id} />
        <span><strong>${name}</strong>
          <small>${info ? info.owners.join(", ") || "No owner groups" : "Owner groups unavailable"}</small>
        </span>
      </button>
      ${count("Firing", row.firing, alertLink(row.id, synthetic, individual))}
      ${count("Critical", row.critical, alertLink(row.id, synthetic, critical))}
      ${count("Silences", row.silences, "#/silences?" + scope)}
      <a class="team-config" data-config=${state} href=${"#/status?" + scope}>${state}</a>
      <span class="team-access" title="Your permission to manage silences">${!known ? "Access unknown" : writable ? "Manage silences" : "Read only"}</span>
    </div>
    ${expanded && html`<${TeamDetails} row=${row} info=${info} synthetic=${synthetic} writable=${writable} />`}
  </li>`;
}

export function Teams({ synthetic }) {
  const teams = useContext(TeamScope);
  const access = useAccess();
  const groups = useApiResource("alerts/groups?silenced=true&inhibited=true&muted=true");
  const silences = useApiResource("silences?active=true&pending=false&expired=false");
  const status = useApiResource("status");
  const config = status.data?.config;
  const [search, setSearch] = useState("");
  const [details, setDetails] = useState({});
  useEffect(() => {
    let current = true;
    setDetails({});
    if (config?.original) {
      teamConfiguration(config.original).then(
        data => { if (current) setDetails({ data }); },
        () => { if (current) setDetails({ error: true }); },
      );
    }
    return () => { current = false; };
  }, [config?.original]);

  const overview = useMemo(() => teamOverview(teams.data ?? [], groups.data, silences.data, synthetic),
    [teams.data, groups.data, silences.data, synthetic]);
  const resources = { teams, alerts: groups, silences, configuration: status };
  const failed = Object.keys(resources).filter(key => resources[key].error);
  const loading = Object.values(resources).some(resource => resource.loading);
  // Report the oldest successful snapshot across these independent polls.
  const snapshots = Object.values(resources).map(resource => resource.updatedAt);
  const updatedAt = snapshots.every(Boolean) ? snapshots.sort()[0] : null;
  function reload() {
    for (const resource of Object.values(resources)) resource.reload();
    access.reload();
  }

  const retained = new Set(config?.teams?.retained);
  const applied = new Set(config?.teams?.applied);
  function configState(id) {
    if (retained.has(id)) return "Retained";
    if (applied.has(id) || (id === "shared" && config)) return "Loaded";
    return "Unknown";
  }
  function toggleSynthetic() {
    const query = new URLSearchParams();
    if (teams.team) query.set("team", teams.team);
    if (!synthetic) query.set("synthetic", "true");
    location.hash = "/teams" + (query.size ? "?" + query : "");
  }
  const needle = search.trim().toLowerCase();
  const rows = overview.rows.filter(({ id }) => id.includes(needle) || teamName(id).toLowerCase().includes(needle) ||
    details.data?.get(id)?.owners.some(group => group.toLowerCase().includes(needle)));

  return html`
    <${PageHeading} title="Teams" updatedAt=${updatedAt} stale=${failed.length} reload=${reload} loading=${loading} />
    <${Metrics} label="All teams and general fallback" items=${[
      ["Loaded teams", teams.data?.length, "teams"],
      ["Firing alerts", teams.data && overview.firing, "bell"],
      ["Critical alerts", teams.data && overview.critical, "critical"],
      ["Active silences", overview.silences, "quiet"],
    ]} />
    ${failed.length > 0 && html`<p class="error" role="alert">Could not refresh ${failed.join(", ")}. Showing previous values where available.</p>`}
    ${details.error && html`<p class="error" role="alert">Could not read owner groups and routing nodes from the effective configuration.</p>`}
    <${ReloadNotice} config=${config} />
    <section class="panel results team-panel" aria-label="Team overview">
      <div class="filter-bar">
        <${Search} value=${search} onChange=${setSearch} placeholder="Search teams or owner groups" />
        <${SyntheticToggle} enabled=${synthetic} onToggle=${toggleSynthetic} />
      </div>
      <div class="team-grid columns" aria-hidden="true">
        <span>Team / Owner groups</span><span>Firing</span><span>Critical</span><span>Active silences</span>
        <span>Configuration</span><span>Your access</span>
      </div>
      ${!teams.data && html`<p class="loading" role="status">${teams.error ? "Team list unavailable." : "Loading teams…"}</p>`}
      ${teams.data && !rows.length && html`<${Empty} icon="teams" title="No matching teams">
        <button class="text-button" onClick=${() => setSearch("")}>Clear search</button>
      </${Empty}>`}
      ${teams.data && html`<ul class="team-rows">
        ${rows.map(row => html`<${TeamRow} key=${row.id} row=${row} info=${details.data?.get(row.id)}
          state=${configState(row.id)} synthetic=${synthetic} expanded=${teams.team === row.id}
          onToggle=${() => teams.onChange(teams.team === row.id ? "" : row.id)} />`)}
      </ul>`}
      <p class="team-footnote">Firing counts include suppressed alerts. Each alert counts once per team and once in the overall totals.</p>
    </section>
  `;
}
