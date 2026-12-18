import { html, useState } from "../vendor/htm-preact.js";
import { requestApi, useApiResource } from "../api.js";
import { SilenceForm } from "./silence-form.js";
import { LocalTime } from "./status.js";

const states = { active: "Active", pending: "Pending", expired: "Expired" };

export function newSilenceAddress({ team, selector, comment }) {
  const query = new URLSearchParams();
  if (team) query.set("team", team);
  if (selector) query.set("selector", selector);
  if (comment) query.set("comment", comment);
  return query.size ? `#/silences/new?${query}` : "#/silences/new";
}

export function silenceAddress(id) {
  return `#/silences/${encodeURIComponent(id)}`;
}

function SilenceCard({ silence, onEnd, detail = false }) {
  const { id, selector, comment, createdBy, startsAt, endsAt, status: { state } } = silence;
  const [ending, setEnding] = useState(false);
  const [error, setError] = useState(null);
  const address = silenceAddress(id);

  async function end() {
    if (ending || !window.confirm("End this silence now?")) return;
    setEnding(true);
    setError(null);
    const result = await requestApi(`silence/${encodeURIComponent(id)}`, { method: "DELETE" });
    setEnding(false);
    if (result.error) setError(result.error);
    else onEnd();
  }

  return html`
    <article class="panel silence-card">
      <div class="silence-card-heading">
        ${detail
          ? html`<h2>${comment}</h2>`
          : html`<h2><a href=${address}>${comment}</a></h2>`}
        <span class="state" data-state=${state}>${states[state]}</span>
      </div>
      <dl>
        <dt>Team</dt><dd>${silence.team === "shared" ? "General fallback" : silence.team}</dd>
        <dt>Selector</dt><dd><code>${selector}</code></dd>
        <dt>Creator</dt><dd>${createdBy}</dd>
        <dt>Start</dt><dd><${LocalTime} value=${startsAt} /></dd>
        <dt>End</dt><dd><${LocalTime} value=${endsAt} /></dd>
        ${detail && html`<dt>Silence ID</dt><dd><code>${id}</code></dd>`}
      </dl>
      <div class="silence-actions">
        ${state === "expired"
          ? html`<a class="button button-small" href=${newSilenceAddress(silence)}>Create again</a>`
          : html`
            <a class="button button-small" href=${`${address}/edit`}>Edit</a>
            <a class="button button-small" href=${newSilenceAddress(silence)}>Copy to new silence</a>
            <button class="button button-small danger" type="button" disabled=${ending}
              onClick=${end}>${ending ? "Ending…" : "End silence"}</button>
          `}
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
  const query = new URLSearchParams(Object.keys(states).map(state => [state, state === selected]));
  if (team) query.set("team", team);
  const { data, error, loading, reload } = useApiResource(`silences?${query}`);

  return html`
    <div class="page-heading">
      <h1>Silences</h1>
      <a class="button apply" href=${newSilenceAddress({ team })}>New silence</a>
    </div>
    <nav class="tabs" aria-label="Silence state">
        ${Object.entries(states).map(([state, label]) => html`
          <a key=${state} href=${`#/silences?${new URLSearchParams(team ? { state, team } : { state })}`}
            aria-current=${selected === state ? "page" : null}>${label}</a>
        `)}
    </nav>
    <${LoadingSilences} loading=${loading} error=${error} />
    <div role="status">
      ${!loading && !error && data?.length === 0 && html`<p class="panel empty">No ${selected} silences.</p>`}
    </div>
    <div class="silence-list">
      ${data?.map(silence => html`
        <${SilenceCard} key=${silence.id} silence=${silence} onEnd=${reload} />
      `)}
    </div>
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
