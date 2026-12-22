import { html, useLayoutEffect, useMemo, useRef, useState } from "../vendor/htm-preact.js";
import { useAccess } from "../access.js";
import { useApiResource } from "../api.js";
import { groupAddress, newSilenceAddress, routingAddress } from "../routes.js";
import { selectorForLabels } from "../selector.js";
import { apiTime, LocalTime } from "../time.js";
import { age, AlertState, Labels, Suppression } from "./alert-details.js";
import { Icon, TeamMark } from "./controls.js";

function Copy({ label, value, icon = "copy" }) {
  const [result, setResult] = useState("");
  useLayoutEffect(() => {
    if (result !== "copied") return;
    const timer = setTimeout(() => setResult(""), 2000);
    return () => clearTimeout(timer);
  }, [result]);

  async function copy() {
    try {
      await navigator.clipboard.writeText(value);
      setResult("copied");
    } catch {
      setResult("manual");
    }
  }
  return html`
    <button class="button button-small" type="button" onClick=${copy} aria-live="polite">
      <${Icon} name=${icon} size=${15} />${result === "copied" ? "Copied" : label}
    </button>
    ${result === "manual" && html`<label class="manual-copy">Select and copy
      <textarea readOnly value=${value} onFocus=${e => e.currentTarget.select()} />
    </label>`}
  `;
}

function Overview({ alert, onLabel }) {
  const annotations = Object.entries(alert.annotations);
  const source = alert.generatorURL;
  return html`
    ${annotations.length > 0 && html`<section>
      <h3>Annotations</h3>
      <dl class="drawer-fields">
        ${annotations.map(([name, value]) => html`<dt>${name}</dt><dd>${value}</dd>`)}
      </dl>
    </section>`}
    <section>
      <div class="drawer-line"><h3>Labels</h3><small>Select a label to filter the list</small></div>
      <${Labels} labels=${alert.labels} onLabel=${onLabel} />
    </section>
    <section>
      <h3>Details</h3>
      <dl class="drawer-fields">
        <dt>Started</dt><dd><${LocalTime} value=${alert.startsAt} /></dd>
        <dt>Last updated</dt><dd><${LocalTime} value=${alert.updatedAt} /></dd>
        <dt>Fingerprint</dt><dd><code>${alert.fingerprint}</code></dd>
        ${source && html`<dt>Source</dt><dd>${/^https?:\/\//i.test(source)
          ? html`<a target="_blank" href=${source} rel="noopener noreferrer">View source <${Icon} name="external" size=${14} /></a>`
          : source}</dd>`}
      </dl>
      <div class="drawer-actions">
        <a class="button button-small" href=${routingAddress({
          fingerprint: alert.fingerprint, synthetic: alert.labels.synthetic === "true",
        })}><${Icon} name="route" size=${15} />Test routing</a>
        <${Copy} label="Copy fingerprint" value=${alert.fingerprint} />
        <${Copy} label="Copy selector" value=${selectorForLabels(alert.labels)} />
      </div>
    </section>
  `;
}

function Routing({ routes, onLabel }) {
  const { canSilence, uncertain } = useAccess();
  const hasSilences = routes.some(({ alert }) => alert.status.silencedBy.length);
  const { data, error } = useApiResource(hasSilences ? "silences?active=true&pending=false&expired=false" : null);
  const silences = useMemo(() => new Map(data?.map(s => [s.id, s])), [data]);

  return html`
    ${hasSilences && error && html`<p role="status">Could not refresh silence details. Showing silence IDs.</p>`}
    ${routes.map(({ group, alert }) => {
      const team = group.team ?? "shared";
      const receivers = Object.entries(group.receivers);
      return html`<article class="panel route-card" key=${group.groupKey}>
        <div class="drawer-line">
          <h3><${TeamMark} team=${team} />${group.team ?? "General fallback"} / ${group.node}</h3>
          <${AlertState} alert=${alert} />
        </div>
        <dl class="drawer-fields">
          ${receivers.length
            ? receivers.map(([key, value]) => html`<dt>${key}</dt><dd><code>${value}</code></dd>`)
            : html`<dt>Receivers</dt><dd>None configured</dd>`}
          <${Suppression} alert=${alert} silences=${!error && hasSilences ? silences : null} />
          <dt>Group labels</dt><dd>${Object.keys(group.labels).length
            ? html`<${Labels} labels=${group.labels} onLabel=${onLabel} />` : "None"}</dd>
          <dt>Group key</dt><dd><code>${group.groupKey}</code></dd>
        </dl>
        <div class="drawer-actions">
          <a class="button button-small" href=${groupAddress(group, alert.labels.synthetic === "true")}><${Icon} name="layers" size=${15} />View group</a>
          ${!uncertain && canSilence(team) && html`
            <a class="button button-small" href=${newSilenceAddress({ team, selector: selectorForLabels(alert.labels) })}>
              <${Icon} name="quiet" size=${15} />Create silence
            </a>`}
        </div>
      </article>`;
    })}
  `;
}

// One optional, unfiltered group snapshot covers every team and suppression
// cause. The list keeps its own filters and refresh cycle.
function MatchingRoutes({ fingerprint, matches, scoped, onLabel }) {
  const [all, setAll] = useState(false);
  const { data, error, loading } = useApiResource(all ? "alerts/groups?silenced=true&inhibited=true&muted=true&fingerprint=" + encodeURIComponent(fingerprint) : null);
  const routes = useMemo(() => {
    if (!all) return matches;
    const pairs = [];
    for (const group of data ?? []) {
      const alert = group.alerts.find(a => a.fingerprint === fingerprint);
      if (alert) pairs.push({ group, alert });
    }
    return pairs;
  }, [all, matches, fingerprint, data]);

  return html`
    <div class="drawer-line route-scope">
      <strong>${all || !scoped ? "All routes" : "Current filters"} · ${routes.length}</strong>
      ${scoped && html`<button type="button" class="text-button" onClick=${() => setAll(!all)}>
        ${all ? "Use list filters" : "Show all routes"}
      </button>`}
    </div>
    ${all && loading && html`<p role="status">Checking all routes…</p>`}
    ${all && error && html`<p class="error" role="alert">Could not refresh all routes. ${data && "Showing previous results."}</p>`}
    ${all && data && !routes.length && html`<p role="status">This alert is no longer in the current groups.</p>`}
    <${Routing} routes=${routes} onLabel=${onLabel} />
  `;
}

export function AlertDrawer({ fingerprint, alerts, offset, total, onInspect, onLabel, loading, stale, updatedAt, scoped }) {
  const dialog = useRef(null);
  const body = useRef(null);
  const [routing, setRouting] = useState(false);
  const index = alerts.findIndex(row => row.key === fingerprint);
  const row = alerts[index];
  const alert = row?.routes[0].alert;
  const elapsed = alert && Date.parse(updatedAt) - apiTime(alert.startsAt).timestamp;
  const close = () => onInspect(null);

  useLayoutEffect(() => {
    const element = dialog.current;
    const opener = document.activeElement;
    const top = window.scrollY;
    element.showModal();
    return () => {
      element.close();
      if (opener?.isConnected) opener.focus({ preventScroll: true });
      window.scrollTo(0, top);
    };
  }, []);
  useLayoutEffect(() => { body.current.scrollTop = 0; }, [fingerprint, routing]);

  return html`
    <dialog ref=${dialog} class="alert-drawer" aria-labelledby="investigation-title"
      onCancel=${event => { event.preventDefault(); close(); }}
      onClick=${event => { if (event.target === dialog.current && event.clientX < dialog.current.getBoundingClientRect().left) close(); }}>
      <div class="drawer-toolbar">
        <span><${Icon} name="bell" size=${16} />Alert details</span>
        ${row && html`
          <span class="position">${offset + index + 1} of ${total}</span>
          <button type="button" aria-label="Previous alert" disabled=${index === 0} onClick=${() => onInspect(alerts[index - 1].key)}>
            <${Icon} name="left" />
          </button>
          <button type="button" aria-label="Next alert" disabled=${index === alerts.length - 1} onClick=${() => onInspect(alerts[index + 1].key)}>
            <${Icon} name="right" />
          </button>`}
        <button type="button" aria-label="Close alert details" onClick=${close}><${Icon} name="close" /></button>
      </div>
      <div class="drawer-heading">
        <h2 id="investigation-title" aria-live="polite">${row?.title ?? fingerprint}</h2>
        ${alert && html`<div class="drawer-line">
          ${alert.labels.severity && html`<span class="state severity" data-level=${alert.labels.severity.toLowerCase()}>${alert.labels.severity}</span>`}
          ${elapsed >= 0 && html`<span>Firing for ${age(elapsed)}</span>`}
          <${Copy} key=${fingerprint} label="Copy link" icon="link" value=${location.href} />
        </div>`}
      </div>
      ${row && html`<div class="tabs" role="group" aria-label="Alert details view">
        <button type="button" aria-pressed=${!routing} onClick=${() => setRouting(false)}>Overview</button>
        <button type="button" aria-pressed=${routing} onClick=${() => setRouting(true)}>Routing</button>
      </div>`}
      <div class="drawer-body" ref=${body}>
        ${stale && !loading && html`<p class="error" role="alert">Could not refresh the list. ${row && "Showing previous results."}</p>`}
        ${!row && (loading || !stale) && html`<p role="status">${loading ? "Loading alert…" : "This alert is no longer visible in the current results."}</p>`}
        ${row && (routing
          ? html`<${MatchingRoutes} fingerprint=${fingerprint} matches=${row.routes} scoped=${scoped} onLabel=${onLabel} />`
          : html`<${Overview} key=${fingerprint} alert=${alert} onLabel=${onLabel} />`)}
      </div>
    </dialog>`;
}
