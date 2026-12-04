import { html, useState } from "../vendor/htm-preact.js";
import { requestApi, useApiResource } from "../api.js";
import { SilenceForm } from "./silence-form.js";
import { LocalTime } from "./status.js";

const states = { active: "Active", pending: "Pending", expired: "Expired" };

export function newSilenceAddress(selector = "", comment = "") {
  const query = new URLSearchParams();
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
      ${!detail && html`<h2><a href=${address}>View silence ${id}</a></h2>`}
      <dl>
        <dt>State</dt><dd class="state" data-state=${state}>${states[state]}</dd>
        <dt>Selector</dt><dd><code>${selector}</code></dd>
        <dt>Creator</dt><dd>${createdBy}</dd>
        <dt>Comment</dt><dd>${comment}</dd>
        <dt>Start</dt><dd><${LocalTime} value=${startsAt} /></dd>
        <dt>End</dt><dd><${LocalTime} value=${endsAt} /></dd>
      </dl>
      <div class="silence-actions">
        ${state === "expired"
          ? html`<a href=${newSilenceAddress(selector, comment)}>Create again</a>`
          : html`
            <a href=${`${address}/edit`}>Edit</a>
            <button type="button" disabled=${ending} onClick=${end}>${ending ? "Ending…" : "End"}</button>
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

export function Silences({ state }) {
  const selected = Object.hasOwn(states, state) ? state : "active";
  return html`<${SilenceList} key=${selected} selected=${selected} />`;
}

function SilenceList({ selected }) {
  const query = new URLSearchParams(Object.keys(states).map(state => [state, state === selected]));
  const { data, error, loading, reload } = useApiResource(`silences?${query}`);

  return html`
    <h1>Silences</h1>
    <div class="silence-actions">
      <nav aria-label="Silence state">
        ${Object.entries(states).map(([state, label]) => html`
          <a key=${state} href=${`#/silences?state=${state}`}
            aria-current=${selected === state ? "page" : null}>${label}</a>
        `)}
      </nav>
      <a href=${newSilenceAddress()}>New silence</a>
    </div>
    <${LoadingSilences} loading=${loading} error=${error} />
    <div role="status">
      ${!loading && data?.length === 0 && html`<p>No ${selected} silences.</p>`}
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

  if (edit && data) return html`<${EditSilence} silence=${data} onSaved=${onSaved} />`;
  return html`<${SilenceDetails} silence=${missing ? null : data} loading=${loading}
    error=${missing ? { message: "This silence does not exist." } : error}
    onEnd=${reload} />`;
}

function SilenceDetails({ silence, loading, error, onEnd }) {
  return html`
    <h1>Silence</h1>
    <p class="silence-back"><a href="#/silences">Back to silences</a></p>
    <${LoadingSilences} loading=${loading} error=${error} />
    ${silence && html`<${SilenceCard} silence=${silence} detail onEnd=${onEnd} />`}
  `;
}

function EditSilence({ silence, onSaved }) {
  const [original] = useState(silence);
  if (original.status.state !== "expired") {
    return html`<${SilenceForm} silence=${original} onSaved=${onSaved} />`;
  }
  return html`<${SilenceDetails} silence=${original} />`;
}
