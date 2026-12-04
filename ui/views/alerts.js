import { html, useLayoutEffect, useState } from "../vendor/htm-preact.js";
import { alertsPath, useApiResource } from "../api.js";
import { joinConditions, labelCondition, selectorForLabels } from "./selector.js";
import { newSilenceAddress, silenceAddress } from "./silences.js";
import { LocalTime } from "./status.js";

function Labels({ labels, onLabel }) {
  return html`
    <ul class="labels" aria-label="Labels">
      ${Object.entries(labels).map(([name, value]) => html`
        <li key=${name}>
          <button type="button" class="label"
            onClick=${() => onLabel(name, value)}><strong>${name}</strong>=${value}</button>
        </li>
      `)}
    </ul>
  `;
}

function Alert({ alert, onLabel }) {
  const { state, silencedBy, inhibitedBy, mutedBy } = alert.status;
  const source = alert.generatorURL;
  return html`
    <li class="alert">
      <div class="alert-header">
        <h3>${alert.labels.alertname || alert.fingerprint}</h3>
        <span class="state" data-state=${state}>${state}</span>
        <a href=${newSilenceAddress(selectorForLabels(alert.labels))}>Silence</a>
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

function Group({ group, open, onToggle, onLabel }) {
  const count = group.alerts.length;
  return html`
    <li class="panel group">
      <div class="group-header">
        <div class="alert-header">
          <h2>
            <button type="button" class="group-toggle" aria-expanded=${open} onClick=${onToggle}>
              <span class="group-arrow" aria-hidden="true"></span>
              <span>${group.receiver.name}</span>
              <span class="count">${count} ${count === 1 ? "alert" : "alerts"}</span>
            </button>
          </h2>
          <a href=${newSilenceAddress(selectorForLabels(group.labels))}>Silence</a>
        </div>
        <${Labels} labels=${group.labels} onLabel=${onLabel} />
      </div>
      ${open && html`
        <ul class="group-alerts" aria-label="Alerts">
          ${group.alerts.map(alert => html`
            <${Alert} key=${alert.fingerprint} alert=${alert} onLabel=${onLabel} />
          `)}
        </ul>
      `}
    </li>
  `;
}

function groupKeys(groups) {
  const occurrences = new Map();
  return groups.map(group => {
    // The API omits group IDs. Preserve the API's ordering for otherwise identical groups.
    const signature = JSON.stringify([group.receiver.name, group.labels]);
    const occurrence = occurrences.get(signature) ?? 0;
    occurrences.set(signature, occurrence + 1);
    return `${signature}:${occurrence}`;
  });
}

export function Alerts({ onApply, ...options }) {
  const { filter, receiver, silenced, inhibited } = options;
  const [draftFilter, setDraftFilter] = useState(filter);
  const [draftReceiver, setDraftReceiver] = useState(receiver);
  const [opened, setOpened] = useState(() => new Set());
  const { data: groups, error, loading } = useApiResource(alertsPath(options));

  useLayoutEffect(() => setDraftFilter(filter), [filter]);
  useLayoutEffect(() => setDraftReceiver(receiver), [receiver]);

  function apply(event) {
    event.preventDefault();
    onApply({ ...options, filter: draftFilter, receiver: draftReceiver });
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
  const receiverError = error?.status === 400 && error.message.startsWith("receiver:");
  const keys = groups ? groupKeys(groups) : [];

  return html`
    <h1>Alerts</h1>
    <form class="panel filters" autocomplete="off" onSubmit=${apply}>
      <div class="field">
        <label for="filter">CEL filter</label>
        <textarea id="filter" rows="2" spellcheck=${false} value=${draftFilter}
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
      <div class="field">
        <label for="receiver">Receiver (regular expression)</label>
        <input id="receiver" type="text" spellcheck=${false} value=${draftReceiver}
          aria-invalid=${receiverError ? "true" : null} aria-describedby=${receiverError ? "receiver-error" : null}
          onInput=${event => setDraftReceiver(event.currentTarget.value)} />
        <div id="receiver-error" role="alert">${receiverError && html`<p class="error">${error.message}</p>`}</div>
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
        <button type="submit" class="apply">Apply</button>
      </div>
    </form>
    <div role="status">
      ${loading && html`<p>Loading alerts…</p>`}
      ${!loading && groups?.length === 0 && html`<p>No alerts match the current filters.</p>`}
    </div>
    <div role="alert">
      ${error && !filterError && !receiverError && html`<p class="error">${error.message}</p>`}
    </div>
    ${groups?.length > 0 && html`
      <ul class="groups" aria-label="Alert groups">
        ${groups.map((group, index) => html`
          <${Group} key=${keys[index]} group=${group} open=${opened.has(keys[index])}
            onToggle=${() => toggleGroup(keys[index])} onLabel=${addLabel} />
        `)}
      </ul>
    `}
  `;
}
