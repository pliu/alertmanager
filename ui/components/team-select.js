import { html } from "../vendor/htm-preact.js";
import { useApiResource } from "../api.js";
import { useAccess } from "../access.js";

export function TeamSelect({ team, onChange, required = false, ...attributes }) {
  const { writable } = useAccess();
  const { data, error } = useApiResource(required ? null : "teams");
  const teams = required ? writable : ["shared", ...(data ?? [])];
  return html`
    <select ...${attributes} required=${required} value=${team} onChange=${event => onChange(event.currentTarget.value)}>
      <option value="">${required ? "Select a team" : "All teams"}</option>
      ${teams.includes("shared") && html`<option value="shared">General fallback</option>`}
      ${team && !teams.includes(team) && html`<option disabled value=${team}>${team} (unavailable)</option>`}
      ${teams.filter(id => id !== "shared").map(id => html`<option key=${id} value=${id}>${id}</option>`)}
      ${!required && error && html`<option disabled>Could not refresh teams</option>`}
    </select>
  `;
}
