import { html } from "../vendor/htm-preact.js";
import { useApiResource } from "../api.js";

export function TeamSelect({ team, onChange, required = false, ...attributes }) {
  const { data: teams, error } = useApiResource("teams");
  return html`
    <select ...${attributes} required=${required} value=${team} onChange=${event => onChange(event.currentTarget.value)}>
      <option value="">${required ? "Select a team" : "All teams"}</option>
      <option value="shared">General fallback</option>
      ${team && team !== "shared" && !teams?.includes(team) && html`
        <option value=${team}>${team}${teams ? " (unavailable)" : ""}</option>
      `}
      ${teams?.map(id => html`<option key=${id} value=${id}>${id}</option>`)}
      ${error && html`<option disabled>Could not refresh teams</option>`}
    </select>
  `;
}
