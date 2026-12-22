import { html, useState } from "../vendor/htm-preact.js";
import { useAccess } from "../access.js";
import { requestApi, useApiResource } from "../api.js";
import { SilenceForm } from "./silence-form.js";
import { newSilenceAddress, silenceAddress } from "../routes.js";
import { Icon, PageHeading, Search, Empty } from "../components/controls.js";
import { TeamSelect } from "../components/team-select.js";
import { LocalTime } from "../time.js";

const states = { active: "Active", pending: "Pending", expired: "Expired" };

function SilenceCard({ silence, onEnd, detail = false }) {
  const { canSilence, admin, uncertain } = useAccess();
  const { id, selector, comment, createdBy, startsAt, endsAt, status: { state } } = silence;
  const [ending, setEnding] = useState(false);
  const [error, setError] = useState(null);
  const address = silenceAddress(id);
  const matches = new URLSearchParams({
    team: silence.team, filter: selector, silenced: true, inhibited: true, synthetic: true, view: "individual",
  });
  const copy = newSilenceAddress({ team: canSilence(silence.team) ? silence.team : "", selector, comment });

  async function end() {
    if (uncertain || ending || !window.confirm("End this silence now?")) return;
    setEnding(true);
    setError(null);
    const result = await requestApi(`silence/${encodeURIComponent(id)}`, { method: "DELETE" });
    setEnding(false);
    if (result.error) setError(result.error);
    else onEnd();
  }

  return html`
    <article class=${detail ? "panel silence-card" : "silence-card"}>
      <div class="silence-card-heading">
        ${detail
          ? html`<h2>${comment}</h2>`
          : html`<h2><a href=${address}>${comment}</a></h2>`}
        <span class="state" data-state=${state}>${states[state]}</span>
      </div>
      <dl>
        <div><dt>Team</dt><dd>${silence.team === "shared" ? "General fallback" : silence.team}</dd></div>
        <div><dt>Creator</dt><dd>${createdBy}</dd></div>
        <div><dt>Start</dt><dd><${LocalTime} value=${startsAt} /></dd></div>
        <div><dt>End</dt><dd><${LocalTime} value=${endsAt} /></dd></div>
        <div class="wide"><dt>Selector</dt><dd><code>${selector}</code></dd></div>
        ${detail && html`<div class="wide"><dt>Silence ID</dt><dd><code>${id}</code></dd></div>`}
      </dl>
      <div class="silence-actions">
        <a class="button button-small" href=${"#/alerts?" + matches}><${Icon} name="bell" size=${15} />View matching alerts</a>
        ${(admin || canSilence(silence.team)) && (state === "expired"
          ? html`<a class="button button-small" href=${copy}>Create again</a>`
          : html`
            <a class="button button-small" href=${`${address}/edit`}>Edit</a>
            <a class="button button-small" href=${copy}>Copy to new silence</a>
            <button class="button button-small danger" type="button" disabled=${ending || uncertain}
              onClick=${end}>${ending ? "Ending…" : "End silence"}</button>
          `)}
      </div>
      <div role="alert">${error && html`<p class="error">${error.message}</p>`}</div>
    </article>
  `;
}

function LoadingSilences({ loading, error }) {
  return html`
    <div role="status">${loading && html`<p>Loading silences…</p>`}</div>
    <div role="alert">${error && html`<p class="error">${error.message}</p>`}</div>
  `;
}

export function Silences({ state, team }) {
  const selected = Object.hasOwn(states, state) ? state : "active";
  return html`<${SilenceList} team=${team} key=${selected} selected=${selected} />`;
}

function SilenceList({ selected, team }) {
  const { canSilence } = useAccess();
  const query = new URLSearchParams(Object.keys(states).map(state => [state, state === selected]));
  if (team) query.set("team", team);
  const { data, error, loading, reload, updatedAt } = useApiResource(`silences?${query}`);
  const [search, setSearch] = useState("");
  const needle = search.trim().toLowerCase();
  const visible = data?.filter(s => [s.team, s.selector, s.comment, s.createdBy, s.id]
    .some(field => field.toLowerCase().includes(needle)));

  return html`
    <${PageHeading} title="Silences" updatedAt=${updatedAt} stale=${error} reload=${reload} loading=${loading}>
      ${canSilence(team) && html`<a class="button apply" href=${newSilenceAddress({ team })}><${Icon} name="plus" size=${16} />New silence</a>`}
    </${PageHeading}>
    <section class="panel results">
      <nav class="tabs" aria-label="Silence state">
          ${Object.entries(states).map(([state, label]) => html`
            <a key=${state} href=${`#/silences?${new URLSearchParams(team ? { state, team } : { state })}`}
              aria-current=${selected === state ? "page" : null}>${label}</a>
          `)}
      </nav>
      <div class="filter-bar">
        <${Search} value=${search} onChange=${setSearch} placeholder="Search silences, selectors, or creators" />
        <${TeamSelect} />
      </div>
      <${LoadingSilences} loading=${loading} error=${error} />
      <div role="status">
        ${!loading && !error && visible?.length === 0 && html`
          <${Empty} icon="quiet" title=${search ? "No matching silences" : "No " + selected + " silences."}>
            ${search && html`<button class="text-button" onClick=${() => setSearch("")}>Clear search</button>`}
          </${Empty}>`}
      </div>
      <div class="silence-list">
        ${visible?.map(silence => html`
          <${SilenceCard} key=${silence.id} silence=${silence} onEnd=${reload} />
        `)}
      </div>
    </section>
  `;
}

export function Silence({ id, edit, onSaved }) {
  // Escape URL delimiters that can appear literally inside a fragment segment.
  const segment = id.replace(/[\\#]/g, encodeURIComponent);
  const { data, error, loading, reload } = useApiResource(`silence/${segment}`);
  const missing = error?.status === 404 || error?.status === 400;

  if (edit && data) return html`<${EditSilence} missing=${missing} silence=${data} onSaved=${onSaved} />`;
  return html`<${SilenceDetails} silence=${missing ? null : data} loading=${loading}
    error=${missing ? { message: "This silence does not exist." } : error}
    onEnd=${reload} />`;
}

function SilenceDetails({ silence, loading, error, onEnd }) {
  return html`
    <div class="page-heading">
      <h1>Silence details</h1>
      <a class="button" href="#/silences">All silences</a>
    </div>
    <${LoadingSilences} loading=${loading} error=${error} />
    ${silence && html`<${SilenceCard} silence=${silence} detail onEnd=${onEnd} />`}
  `;
}

function EditSilence({ silence, missing, onSaved }) {
  const [original] = useState(silence);
  if (original.status.state !== "expired") {
    const stale = missing || silence.status.state === "expired" || silence.updatedAt !== original.updatedAt;
    return html`<${SilenceForm} stale=${stale} silence=${original} onSaved=${onSaved} />`;
  }
  return html`<${SilenceDetails} silence=${original} />`;
}
