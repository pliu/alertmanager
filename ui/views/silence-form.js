import { html, useLayoutEffect, useRef, useState } from "../vendor/htm-preact.js";
import { requestApi, saveSilence } from "../api.js";
import { calculateEnd, formatDuration, parseDuration } from "../duration.js";
import { useAccess } from "../access.js";
import { TeamSelect } from "../components/team-select.js";
import { apiTime } from "../time.js";

const creatorKey = "alertmanager.silence.creator";

function rememberedCreator() {
  try {
    return localStorage.getItem(creatorKey) ?? "";
  } catch {
    return "";
  }
}

function rememberCreator(name) {
  try {
    localStorage.setItem(creatorKey, name);
  } catch {
    // The form also works without browser storage.
  }
}

function localInput(timestamp, leapSecond = false) {
  const time = new Date(timestamp);
  const local = new Date(0);
  local.setUTCFullYear(time.getFullYear(), time.getMonth(), time.getDate());
  local.setUTCHours(time.getHours(), time.getMinutes(), time.getSeconds(), time.getMilliseconds());
  const text = local.toISOString().replace("T", " ").slice(0, -1);
  return leapSecond ? text.replace(/:59(?=\.\d{3}$)/, ":60") : text;
}

function parseLocalInput(input, original) {
  const parts = /^((?:\d{4}|[+-]\d{6})-\d{2}-\d{2})[ T](\d{2}:\d{2})(?::(\d{2})(?:\.(\d{1,3}))?)?$/.exec(input);
  if (!parts) return null;
  const [, date, time, seconds = "00", fraction = ""] = parts;
  const normalized = `${date} ${time}:${seconds}.${fraction.padEnd(3, "0")}`;
  // A repeated local hour can represent two instants. Preserve the original one.
  const { timestamp: originalTime, leapSecond } = apiTime(original);
  if (localInput(originalTime, leapSecond) === normalized) {
    return { timestamp: originalTime, wire: original };
  }
  const timestamp = Date.parse(normalized.replace(" ", "T"));
  const year = new Date(timestamp).getUTCFullYear();
  if (year < 0 || year > 9999 || !Number.isFinite(timestamp) || localInput(timestamp) !== normalized) return null;
  return { timestamp, wire: new Date(timestamp).toISOString() };
}

function initialTiming(silence) {
  const now = Date.now();
  const originalStart = silence?.startsAt ?? new Date(now).toISOString();
  const originalEnd = silence?.endsAt ?? new Date(now + 7_200_000).toISOString();
  const start = apiTime(originalStart);
  const end = apiTime(originalEnd);
  return {
    start: silence ? localInput(start.timestamp, start.leapSecond) : "",
    duration: formatDuration(end.timestamp - start.timestamp),
    end: localInput(end.timestamp, end.leapSecond),
    basis: silence ? "end" : "duration",
    originalStart,
    originalEnd,
  };
}

function Field({ id, label, error, hint, children }) {
  const describedBy = [hint && `${id}-hint`, error && `${id}-error`].filter(Boolean).join(" ");
  return html`
    <div class="field">
      <label for=${id}>${label}</label>
      ${children({
        id,
        "aria-invalid": error ? "true" : null,
        "aria-describedby": describedBy || null,
      })}
      ${hint && html`<p class="field-hint" id=${`${id}-hint`}>${hint}</p>`}
      <div id=${`${id}-error`} role="alert">${error && html`<p class="error">${error}</p>`}</div>
    </div>
  `;
}

export function SilenceForm({ silence, initialTeam = "", stale = false, selector: prefill = "", comment: initialComment = "", onSaved }) {
  const { canSilence, user, admin, uncertain } = useAccess();
  const [team, setTeam] = useState(silence?.team ?? initialTeam);
  const [selector, setSelector] = useState(silence?.selector ?? prefill);
  const [createdBy, setCreatedBy] = useState(() => silence?.createdBy ?? user ?? rememberedCreator());
  const [comment, setComment] = useState(silence?.comment ?? initialComment);
  const [timing, setTiming] = useState(() => initialTiming(silence));
  const [preview, setPreview] = useState({});
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState(null);
  const [submitted, setSubmitted] = useState(false);
  const previewRequest = useRef(null);
  const saveRequest = useRef(null);
  const form = useRef(null);

  const startNow = !silence && !timing.start.trim();
  const relative = startNow && timing.basis === "duration";
  const startInput = startNow ? { timestamp: Date.now() } : parseLocalInput(timing.start, timing.originalStart);
  const start = startInput?.timestamp ?? null;
  const parsedDuration = parseDuration(timing.duration);
  const enteredEnd = timing.basis === "end" ? parseLocalInput(timing.end, timing.originalEnd) : null;
  const end = timing.basis === "duration"
    ? calculateEnd(start, parsedDuration)
    : enteredEnd?.timestamp ?? null;
  const duration = timing.basis === "duration" || start === null || end === null || end < start
    ? timing.duration
    : formatDuration(end - start);
  const endInput = timing.basis === "end" ? timing.end : end === null ? "" : localInput(end);

  const errors = {
    team: team ? null : "Choose a team or the general fallback.",
    selector: !selector.trim() ? "Enter a CEL selector." : null,
    start: start === null ? "Enter a valid local start time." : null,
    duration: timing.basis === "duration" && (parsedDuration === null || parsedDuration <= 0)
      ? "Enter a positive duration, such as 2h or 1h30m." : null,
    end: timing.basis === "end" && end === null ? "Enter a valid local end time." : null,
    creator: !createdBy.trim() ? "Enter a creator." : null,
    comment: !comment.trim() ? "Enter a comment." : null,
  };
  if (timing.basis === "duration" && start !== null && end === null && !errors.duration) {
    errors.duration = "The duration puts the end time outside the supported range.";
  }
  if (start !== null && end !== null && end <= start) {
    errors.end = "The end must be after the start.";
  }

  function changeTiming(field, value) {
    setSaveError(null);
    setTiming({
      ...timing,
      duration,
      end: endInput,
      [field]: value,
      basis: field === "start" ? timing.basis : field,
    });
  }

  async function runPreview() {
    previewRequest.current?.abort();
    if (!selector.trim()) {
      setPreview({ error: { status: 400, message: "Enter a CEL selector to preview." } });
      return;
    }
    const controller = new AbortController();
    previewRequest.current = controller;
    setPreview({ loading: true });
    const result = await requestApi(`alerts?${new URLSearchParams({ team, filter: selector, limit: 20 })}`, {
      signal: controller.signal,
    });
    if (!controller.signal.aborted) setPreview(result);
  }

  useLayoutEffect(() => () => {
    previewRequest.current?.abort();
    saveRequest.current?.abort();
  }, []);

  function updateSelector(event) {
    previewRequest.current?.abort();
    setPreview({});
    setSaveError(null);
    setSelector(event.currentTarget.value);
  }

  async function save(event) {
    event.preventDefault();
    if (saveRequest.current || stale || uncertain) return;
    setSubmitted(true);
    setSaveError(null);

    const invalid = Object.entries(errors).find(([, error]) => error)?.[0];
    if (invalid) {
      form.current.querySelector(`#silence-${invalid}`).focus();
      return;
    }
    if (!relative && end <= Date.now()) {
      setSaveError({ field: "end", message: "The end must be in the future." });
      form.current.querySelector("#silence-end").focus();
      return;
    }

    const controller = new AbortController();
    saveRequest.current = controller;
    setSaving(true);
    const { data, error } = await saveSilence({
      team,
      id: silence?.id,
      expectedUpdatedAt: silence?.updatedAt,
      selector,
      startsAt: startInput.wire,
      ...(relative ? { durationMs: parsedDuration } : { endsAt: enteredEnd?.wire ?? new Date(end).toISOString() }),
      createdBy,
      comment,
    }, controller.signal);
    if (controller.signal.aborted) return;
    saveRequest.current = null;
    setSaving(false);
    if (error) {
      const field = error.message.startsWith("team:") ? "team"
        : error.message.startsWith("selector:") ? "selector"
        : error.message.startsWith("ends_at") ? "end" : null;
      setSaveError({ ...error, field });
      return;
    }
    if (!user) rememberCreator(createdBy);
    onSaved(data.silenceID);
  }

  function fieldError(name) {
    const timingField = name === "start" || name === "duration" || name === "end";
    return ((submitted || timingField) && errors[name]) || (saveError?.field === name ? saveError.message : null);
  }

  if (!canSilence(team) && !(silence && admin)) {
    return html`<p role="alert">You cannot manage silences for this team.</p>`;
  }

  return html`
    <div class="page-heading"><h1>${silence ? "Edit silence" : "New silence"}</h1></div>
    ${stale && html`<p class="error" role="alert">This silence has changed or ended. Copy your draft before reloading or creating a new silence.</p>`}
    ${uncertain && html`<p role="alert">Cannot verify permissions. Saving is paused until access refreshes.</p>`}
    <form class="panel silence-form" ref=${form} noValidate onSubmit=${save}>
      ${silence && html`<p>Only the end time and comment can change. Create a new silence for a different team, selector or start time.</p>`}
      <${Field} id="silence-team" label="Team" error=${fieldError("team")}
        hint="Applies to matching alerts on every node owned by this team.">
        ${attributes => silence
          ? html`<input ...${attributes} readOnly value=${team === "shared" ? "General fallback" : team} />`
          : html`<${TeamSelect} ...${attributes} required team=${team} onChange=${next => {
              previewRequest.current?.abort();
              setPreview({});
              setSaveError(null);
              setTeam(next);
            }} />`}
      </${Field}>
      <${Field} id="silence-selector" label="CEL selector"
        error=${fieldError("selector") || (preview.error?.status === 400 ? preview.error.message : null)}>
        ${attributes => html`<textarea ...${attributes} readOnly=${!!silence} rows="3" spellcheck=${false} required
          placeholder='labels.alertname == "InstanceDown"' value=${selector} onInput=${updateSelector}></textarea>`}
      </${Field}>
      <div class="selector-preview">
        <button class="button button-small" type="button" disabled=${!team} onClick=${runPreview}>Preview matches</button>
        <div role="status">
          ${preview.loading && html`<p>Loading preview…</p>`}
          ${preview.data && html`<p>${preview.data.total} matching ${preview.data.total === 1 ? "alert" : "alerts"}${preview.data.total > 20 ? " (showing the first 20)" : ""}</p>`}
        </div>
        <div role="alert">
          ${preview.error && preview.error.status !== 400 && html`<p class="error">${preview.error.message}</p>`}
        </div>
        ${preview.data?.total > 0 && html`
          <ul aria-label="Matching alerts">
            ${preview.data.items.map(alert => html`
              <li key=${alert.fingerprint}>
                ${Object.entries(alert.labels).map(([name, value]) => `${name}=${JSON.stringify(value)}`).join(", ")}
              </li>
            `)}
          </ul>
        `}
      </div>
      <${Field} id="silence-start" label="Start (local time)" error=${fieldError("start")}
        hint="Leave blank to start when saved. For a scheduled start, use YYYY-MM-DD HH:MM.">
        ${attributes => html`<input ...${attributes} type="text" placeholder="Now" readOnly=${!!silence} value=${timing.start}
          onInput=${event => changeTiming("start", event.currentTarget.value)} />`}
      </${Field}>
      <${Field} id="silence-duration" label="Duration" error=${fieldError("duration")} hint="For example, 2h or 1h30m.">
        ${attributes => html`<input ...${attributes} type="text" value=${duration}
          onInput=${event => changeTiming("duration", event.currentTarget.value)} />`}
      </${Field}>
      <${Field} id="silence-end" label=${relative ? "Estimated end (local time)" : "End (local time)"} error=${fieldError("end")}>
        ${attributes => html`<input ...${attributes} type="text" required value=${endInput}
          aria-describedby=${["silence-start-hint", attributes["aria-describedby"]].filter(Boolean).join(" ")}
          onInput=${event => changeTiming("end", event.currentTarget.value)} />`}
      </${Field}>
      <${Field} id="silence-creator" label="Creator" error=${fieldError("creator")}>
        ${attributes => html`<input ...${attributes} type="text" required readOnly=${!!silence || !!user} value=${createdBy}
          onInput=${event => setCreatedBy(event.currentTarget.value)} />`}
      </${Field}>
      <${Field} id="silence-comment" label="Comment" error=${fieldError("comment")}>
        ${attributes => html`<textarea ...${attributes} rows="3" required value=${comment}
          onInput=${event => setComment(event.currentTarget.value)}></textarea>`}
      </${Field}>
      <div>
        <div class="silence-actions form-actions">
          <a class="button" href=${silence ? `#/silences/${encodeURIComponent(silence.id)}` : "#/silences"}>Cancel</a>
          <button type="submit" class="button apply" disabled=${saving || stale || uncertain}>${saving ? "Saving…" : "Save silence"}</button>
        </div>
        <div role="alert">${saveError && !saveError.field && html`<p class="error">${saveError.message}</p>`}</div>
      </div>
    </form>
  `;
}
