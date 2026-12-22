import { createContext, html, useContext } from "../vendor/htm-preact.js";
import { useAccess } from "../access.js";
import { Icon } from "./controls.js";

export const TeamScope = createContext(null);

export function TeamSelect({ required = false, team: formTeam, onChange: onFormChange, ...attributes }) {
  const { writable } = useAccess();
  const { data, error, team, onChange } = useContext(TeamScope);
  const teams = required ? writable : ["shared", ...(data ?? [])];
  const selected = required ? formTeam : team;
  const change = required ? onFormChange : onChange;
  const select = html`
    <select ...${attributes} aria-label="Team" required=${required}
      value=${selected} onChange=${event => change(event.currentTarget.value)}>
      <option value="">${required ? "Select a team" : "All teams"}</option>
      ${teams.includes("shared") && html`<option value="shared">General fallback</option>`}
      ${selected && !teams.includes(selected) && html`<option disabled value=${selected}>${selected} (unavailable)</option>`}
      ${teams.filter(id => id !== "shared").map(id => html`<option key=${id} value=${id}>${id}</option>`)}
      ${!required && error && html`<option disabled>Could not refresh teams</option>`}
    </select>`;
  return required ? select : html`<label class="picker"><${Icon} name="teams" size=${16} />${select}<${Icon} name="down" size=${14} /></label>`;
}
