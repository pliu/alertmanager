import { html, render, useLayoutEffect, useState } from "./vendor/htm-preact.js";
import { TeamSelect } from "./components/team-select.js";
import { Alerts } from "./views/alerts.js";
import { SilenceForm } from "./views/silence-form.js";
import { silenceAddress } from "./routes.js";
import { Silence, Silences } from "./views/silences.js";
import { Status } from "./views/status.js";

function App() {
  const [address, setAddress] = useState(() => location.hash);
  useLayoutEffect(() => {
    const readAddress = () => setAddress(location.hash);
    window.addEventListener("hashchange", readAddress);
    return () => window.removeEventListener("hashchange", readAddress);
  }, []);

  const fragment = address.slice(1) || "/alerts";
  const [path] = fragment.split("?", 1);
  const query = new URLSearchParams(fragment.slice(path.length + 1));
  const team = query.get("team") ?? "";
  const node = query.get("node") ?? "";
  const teamSearch = team ? `?${new URLSearchParams({ team })}` : "";
  const silenceRoute = /^\/silences\/([^/]+)(\/edit)?$/.exec(path);

  function changeTeam(next) {
    query.delete("node");
    if (next) query.set("team", next);
    else query.delete("team");
    location.hash = query.size ? `${path}?${query}` : path;
  }

  function showSilence(id) {
    location.hash = silenceAddress(id);
    setAddress(location.hash);
  }

  function showAlerts({ filter, node, silenced, inhibited }) {
    const params = new URLSearchParams();
    if (team) params.set("team", team);
    if (filter.trim()) params.set("filter", filter);
    if (node) params.set("node", node);
    if (silenced) params.set("silenced", "true");
    if (inhibited) params.set("inhibited", "true");
    const search = params.toString();
    location.hash = search ? `/alerts?${search}` : "/alerts";
    setAddress(location.hash);
  }

  let view;
  switch (path) {
    case "/alerts":
      view = html`<${Alerts} key=${team} team=${team}
        filter=${query.get("filter") ?? ""}
        node=${team && node && !node.includes("/") ? team + "/" + node : node}
        silenced=${query.get("silenced") === "true"}
        inhibited=${query.get("inhibited") === "true"}
        onApply=${showAlerts}
      />`;
      break;
    case "/status":
      view = html`<${Status} key=${team} team=${team} />`;
      break;
    case "/silences":
      view = html`<${Silences} key=${team} team=${team} state=${query.get("state")} />`;
      break;
    case "/silences/new":
      view = html`<${SilenceForm} key=${fragment} initialTeam=${team} selector=${query.get("selector") ?? ""}
        comment=${query.get("comment") ?? ""} onSaved=${showSilence} />`;
      break;
    default:
      if (silenceRoute) {
        view = html`<${Silence} key=${path} id=${silenceRoute[1]} edit=${Boolean(silenceRoute[2])}
          onSaved=${showSilence} />`;
      } else {
        view = html`<h1>Not found</h1><p><a href="#/alerts">Go to alerts</a></p>`;
      }
  }

  return html`
    <a class="skip-link" href="#main-content" onClick=${event => {
      event.preventDefault();
      document.getElementById("main-content").focus();
    }}>Skip to content</a>
    <header class="site-header">
      <div class="shell header-content">
        <a class="site-name" href="#/alerts">
          <span class="site-mark" aria-hidden="true"></span>
          Alertmanager
        </a>
        <nav class="site-nav" aria-label="Main">
          <a href=${"#/alerts" + teamSearch} aria-current=${path === "/alerts" ? "page" : null}>Alerts</a>
          <a href=${"#/silences" + teamSearch} aria-current=${path === "/silences" || path.startsWith("/silences/") ? "page" : null}>Silences</a>
          <a href=${"#/status" + teamSearch} aria-current=${path === "/status" ? "page" : null}>Status</a>
        </nav>
        ${(path === "/alerts" || path === "/status" || path === "/silences") && html`
          <label class="team-picker"><span>Team</span>
            <${TeamSelect} aria-label="Team" team=${team} onChange=${changeTeam} />
          </label>
        `}
      </div>
    </header>
    <main id="main-content" class="shell" tabindex="-1">${view}</main>
  `;
}

render(html`<${App} />`, document.getElementById("app"));
