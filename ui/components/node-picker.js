import { html } from "../vendor/htm-preact.js";
import { useApiResource } from "../api.js";
import { Icon } from "./controls.js";

export function NodePicker({ team, node, onChange, allowAll = false }) {
  const path = team ? `routes?${new URLSearchParams({ team })}` : "routes";
  const { data: nodes, error } = useApiResource(path);
  return html`
    <label class="picker node-picker">
      <${Icon} name="route" size=${16} />
      <select id="node" aria-label="Routing node" value=${node}
        onChange=${event => onChange(event.currentTarget.value)}>
        ${allowAll && html`<option value="">All nodes</option>`}
        ${node && !nodes?.includes(node) && html`
          <option value=${node}>${node}${nodes ? " (unavailable)" : ""}</option>
        `}
        ${nodes?.map(id => html`
          <option key=${id} value=${id}>${team ? id.slice(id.indexOf("/") + 1) : id}</option>
        `)}
        ${error && html`<option disabled>Could not refresh nodes</option>`}
      </select><${Icon} name="down" size=${14} />
    </label>
  `;
}
