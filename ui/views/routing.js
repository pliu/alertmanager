import { html, useLayoutEffect, useRef, useState } from "../vendor/htm-preact.js";
import { useApiResource } from "../api.js";
import { useTeamConfiguration } from "../configuration.js";
import { groupAddress, routingAddress } from "../routes.js";
import { Icon, PageHeading, RouteFields, SyntheticToggle, TeamMark } from "../components/controls.js";
import { NodePicker } from "../components/node-picker.js";
import { TeamSelect } from "../components/team-select.js";
import { RouteTester } from "../components/route-tester.js";

function RouteTree({ config, selected, groups, link }) {
  const tree = useRef(null);
  useLayoutEffect(() => {
    const current = tree.current.querySelector("[aria-current]");
    if (current) {
      const top = current.offsetTop;
      const { scrollTop, clientHeight } = tree.current;
      if (top < scrollTop || top + current.offsetHeight > scrollTop + clientHeight) {
        tree.current.scrollTop = top - clientHeight / 2;
      }
    }
  }, [selected, config]);

  function branches(team, routes) {
    return html`<ul>${routes.map(route => {
      const id = team + "/" + route.name;
      const count = groups ? groups[id] ?? 0 : "—";
      return html`<li key=${id}>
        <a href=${link(id)} aria-current=${id === selected ? "true" : null}>
          ${route.name}<span class="count">${count}</span>
        </a>
        ${route.routes.length > 0 && branches(team, route.routes)}
      </li>`;
    })}</ul>`;
  }
  return html`<nav ref=${tree} class="route-tree" aria-label="Routing tree">
    ${Array.from(config, ([team, { branches: roots }]) => html`<section key=${team}>
      <h3><${TeamMark} team=${team} />${team === "shared" ? "General fallback" : team}</h3>
      ${branches(team, roots)}
    </section>`)}
  </nav>`;
}

function CurrentGroups({ node, synthetic, toggle, updatedAt }) {
  const [offset, setOffset] = useState(0);
  const path = "alerts/groups?" + new URLSearchParams({ node, synthetic, limit: 50, offset });
  const { data, error, reload } = useRoutingResource(path);
  const lastUpdate = useRef(updatedAt);
  useLayoutEffect(() => {
    if (lastUpdate.current && lastUpdate.current !== updatedAt) reload();
    lastUpdate.current = updatedAt;
  }, [updatedAt]);
  const groups = data?.items;
  return html`<section class="panel route-groups">
    <div class="panel-heading">
      <h2>Current groups ${groups && html`<span class="count">${data.total}</span>`}</h2>
      <${SyntheticToggle} enabled=${synthetic} onToggle=${toggle} />
    </div>
    ${!groups ? html`<p>${error ? "Group counts unavailable." : "Loading groups…"}</p>` : !groups.length
      ? html`<p>No visible groups match this node directly.</p>`
      : groups.map(group => html`<a key=${group.groupKey}
          class="group-link" href=${groupAddress(group, synthetic)}>
          <${Icon} name="layers" size=${17} />
          <${RouteFields} values=${group.labels} empty="All alerts" />
          <span>${group.alertCount} ${group.alertCount === 1 ? "alert" : "alerts"}</span>
          <${Icon} name="right" size=${16} />
        </a>`)}
    ${offset > 0 && html`<button class="text-button" onClick=${() => setOffset(offset - 50)}>Previous groups</button>`}
    ${data?.nextOffset != null && html`<button class="text-button" onClick=${() => setOffset(data.nextOffset)}>Next groups</button>`}
  </section>`;
}

function NodeDetails({ team, route }) {
  const grouping = route.group_by;
  return html`<section class="panel route-details">
    <div class="panel-heading">
      <h2><${TeamMark} team=${team} />${team === "shared" ? "General fallback" : team} / ${route.name}</h2>
      <a href=${"#/status?" + new URLSearchParams({ team })}>Configuration</a>
    </div>
    <div class="route-settings">
      ${team === "shared" ? html`<p>Used when no team matches the alert.</p>` : html`
        <h3>CEL selector</h3>
        <pre><code>${route.selector}</code></pre>
        <p>${route.routes.length > 0 && "This node receives the group if no child matches. "}
          ${route.continue === "true" ? "Continue checking siblings on match." : "Stop checking siblings on match."}</p>
      `}
      <dl>
        <dt>Receivers</dt><dd><${RouteFields} values=${route.receivers} empty="None configured" /></dd>
        <dt>Group by</dt><dd>${grouping[0] === "..." ? "All labels" : grouping.length
          ? html`<div class="route">${grouping.map(key => html`<code key=${key}>${key}</code>`)}</div>`
          : "No labels"}</dd>
        ${route.active_time_intervals?.length > 0 && html`<dt>Active intervals</dt><dd>${route.active_time_intervals.join(", ")}</dd>`}
        ${route.mute_time_intervals?.length > 0 && html`<dt>Mute intervals</dt><dd>${route.mute_time_intervals.join(", ")}</dd>`}
      </dl>
      <dl class="route-timers">
        <div><dt>Group wait</dt><dd>${route.group_wait}</dd></div>
        <div><dt>Group interval</dt><dd>${route.group_interval}</dd></div>
        <div><dt>Repeat interval</dt><dd>${route.repeat_interval}</dd></div>
      </dl>
    </div>
  </section>`;
}

// Keep the tester mounted when following a prediction across teams, but
// never pair the previous team's configuration or counts with a new scope.
function useRoutingResource(path) {
  const resource = useApiResource(path, { clearOnNotFound: true });
  return resource.loadedPath === path ? resource : { ...resource, data: null, updatedAt: null };
}

export function Routing({ team, node, synthetic, fingerprint }) {
  const scope = new URLSearchParams(team ? { team } : {});
  const status = useRoutingResource(team ? "status?" + scope : "status");
  const groups = useRoutingResource("alerts/groups?limit=1&overview=true&synthetic=" + synthetic + (team ? "&" + scope : ""));
  const { data: config, error } = useTeamConfiguration(status.data?.config.original);
  const [testing, setTesting] = useState(Boolean(fingerprint));
  const byNode = groups.data ? groups.data.stats.nodeGroups ?? {} : null;

  const first = config?.keys().next().value;
  const selected = node || (first && first + "/" + config.get(first).nodes[0]?.name);
  const [owner] = selected?.split("/") ?? [];
  const route = config?.get(owner)?.nodes.find(item => owner + "/" + item.name === selected);
  const link = next => routingAddress({ team, node: next, synthetic });
  const updatedAt = status.updatedAt && groups.updatedAt && [status.updatedAt, groups.updatedAt].sort()[0];
  return html`
    <${PageHeading} title="Routing" updatedAt=${updatedAt} stale=${status.error || groups.error}
      loading=${status.loading || groups.loading} reload=${() => { status.reload(); groups.reload(); }}>
      <div class="route-actions">
        <${TeamSelect} />
        <button class="button apply" aria-expanded=${testing} onClick=${() => setTesting(!testing)}>
          <${Icon} name=${testing ? "close" : "route"} size=${16} />${testing ? "Close tester" : "Test routing"}
        </button>
      </div>
    </${PageHeading}>
    ${testing && html`<${RouteTester} fingerprint=${fingerprint} team=${team} synthetic=${synthetic} />`}
    ${status.error && html`<p class="error" role="alert">${status.error.message} ${status.data && "Showing the last known configuration."}</p>`}
    ${groups.error && html`<p class="error" role="alert">Could not refresh groups. ${groups.data && "Showing the last known counts."}</p>`}
    ${error && html`<p class="error" role="alert">Could not read the effective routing configuration.</p>`}
    ${!config && !error && !status.error && html`<p role="status">Loading routing tree…</p>`}
    ${config && html`<div class="routing-layout">
      <section class="panel route-browser">
        <div class="panel-heading"><h2>Route tree</h2><small>Groups</small></div>
        <${NodePicker} key=${team} team=${team} node=${selected}
          onChange=${next => { location.hash = link(next); }} />
        <${RouteTree} config=${config} selected=${selected} groups=${byNode} link=${link} />
      </section>
      ${!route ? html`<p class="panel loading" role="status">This node is unavailable. Select a node in the tree.</p>` : html`
        <div>
          <${NodeDetails} team=${owner} route=${route} />
          <${CurrentGroups} key=${selected} node=${selected} updatedAt=${groups.updatedAt}
            synthetic=${synthetic} toggle=${() => { location.hash = routingAddress({ team, node, synthetic: !synthetic }); }} />
        </div>
      `}
    </div>`}
  `;
}
