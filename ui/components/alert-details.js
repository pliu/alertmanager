import { html } from "../vendor/htm-preact.js";
import { silenceAddress } from "../routes.js";
import { LocalTime } from "../time.js";

export function Labels({ labels, onLabel }) {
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

export function age(milliseconds) {
  const minutes = Math.floor(milliseconds / 60_000);
  if (minutes < 1) return "<1m";
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ${minutes % 60}m`;
  return `${Math.floor(hours / 24)}d ${hours % 24}h`;
}

export function AlertState({ alert }) {
  const { state, silencedBy, inhibitedBy, mutedBy } = alert.status;
  const stateLabel = state === "suppressed"
    ? [inhibitedBy.length && "Inhibited", silencedBy.length && "Silenced",
      mutedBy.length && "Time muted"].filter(Boolean).join(" · ") || "Suppressed"
    : state;
  return html`<span class="state" data-state=${state}>${stateLabel}</span>`;
}

export function Suppression({ alert, silences }) {
  const { silencedBy, inhibitedBy, mutedBy } = alert.status;
  return html`
    ${silencedBy.length > 0 && html`
      <dt>Silenced by</dt>
      <dd>${silencedBy.map(id => {
        const silence = silences?.get(id);
        return html`<div key=${id}>
          <a href=${silenceAddress(id)} title=${id}>${silence?.comment || id}</a>
          ${silence && html`<small>Ends <${LocalTime} value=${silence.endsAt} /></small>`}
        </div>`;
      })}</dd>
    `}
    ${inhibitedBy.length > 0 && html`<dt>Inhibited by</dt><dd>${inhibitedBy.join(", ")}</dd>`}
    ${mutedBy.length > 0 && html`<dt>Muted by time interval</dt><dd>${mutedBy.join(", ")}</dd>`}
  `;
}
