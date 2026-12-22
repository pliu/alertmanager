import { html, render, useLayoutEffect, useState } from "./vendor/htm-preact.js";
import { Access } from "./access.js";
import { useApiResource } from "./api.js";
import { Icon, TeamMark } from "./components/controls.js";
import { TeamScope } from "./components/team-select.js";
import { Canary } from "./views/canary.js";
import { Alerts } from "./views/alerts.js";
import { Routing } from "./views/routing.js";
import { SilenceForm } from "./views/silence-form.js";
import { silenceAddress } from "./routes.js";
import { Silence, Silences } from "./views/silences.js";
import { Status } from "./views/status.js";
import { Teams } from "./views/teams.js";

const guest = { user: null, writable: [], admin: false };

function App() {
  const { data, error, reload } = useApiResource("access");
  // The proxy returns 401 from the identity endpoint for a guest.
  // Public views must keep working while login is unavailable.
  const access = {
    ...(data ?? guest), uncertain: Boolean(error && data),
    known: error ? error.status === 401 : Boolean(data), reload,
  };
  return html`<${Access.Provider} value=${access}>
    <${Workspace} key=${access.user} user=${access.user} login=${error?.status === 401} />
  </${Access.Provider}>`;
}

function Workspace({ user, login }) {
  const teams = useApiResource("teams");
  const [dark, setDark] = useState(() => {
    try {
      const theme = localStorage.getItem("alertmanager.theme");
      if (theme) return theme === "dark";
    } catch { /* Browser storage is optional. */ }
    return matchMedia("(prefers-color-scheme: dark)").matches;
  });
  useLayoutEffect(() => {
    document.documentElement.dataset.theme = dark ? "dark" : "light";
  }, [dark]);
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
  const rawNode = query.get("node") ?? "";
  const node = team && rawNode && !rawNode.includes("/") ? team + "/" + rawNode : rawNode;
  const group = query.get("group") ?? "";
  const receiver = query.get("receiver") ?? "";
  const fingerprint = query.get("alert") ?? "";
  const teamSearch = team ? `?${new URLSearchParams({ team })}` : "";
  const silenceRoute = /^\/silences\/([^/]+)(\/edit)?$/.exec(path);

  const section = path.startsWith("/silences/") ? "/silences" : path;
  const scoped = ["/alerts", "/silences", "/status", "/teams", "/routing"].includes(path);
  function teamLink(next) {
    const params = scoped ? new URLSearchParams(query) : new URLSearchParams();
    params.delete("node");
    params.delete("group");
    params.delete("receiver");
    params.delete("alert");
    if (next) params.set("team", next);
    else params.delete("team");
    return "#" + (scoped ? path : "/alerts") + (params.size ? "?" + params : "");
  }
  const nav = [
    ["/alerts", "Alerts", "bell"], ["/silences", "Silences", "quiet"],
    ["/teams", "Teams", "teams"], ["/routing", "Routing", "route"],
    ["/canary", "Canary", "pulse"], ["/status", "Status", "server"],
  ];
  useLayoutEffect(() => {
    document.title = (nav.find(([route]) => route === section)?.[1] ?? "Not found") + " · Alertmanager";
    window.scrollTo(0, 0);
  }, [path]);

  function showSilence(id) {
    location.hash = silenceAddress(id);
    setAddress(location.hash);
  }

  // Opening the drawer creates one history entry. Moving between alerts
  // replaces that entry, so Back always returns to the original list.
  function inspect(next) {
    if (!next && history.state?.alertDrawer) {
      history.back();
      return;
    }
    const params = new URLSearchParams(query);
    if (next) params.set("alert", next);
    else params.delete("alert");
    const hash = "#/alerts" + (params.size ? "?" + params : "");
    if (fingerprint) history.replaceState(next ? history.state : null, "", hash);
    else history.pushState({ alertDrawer: true }, "", hash);
    setAddress(location.hash);
  }

  function showAlerts({ filter, node, silenced, inhibited, synthetic, individual, groupKey = group, receiverKey = receiver }) {
    const params = new URLSearchParams();
    if (team) params.set("team", team);
    if (groupKey) params.set("group", groupKey);
    if (receiverKey) params.set("receiver", receiverKey);
    if (individual) params.set("view", "individual");
    if (filter.trim()) params.set("filter", filter);
    if (node) params.set("node", node);
    if (silenced) params.set("silenced", "true");
    if (inhibited) params.set("inhibited", "true");
    if (synthetic) params.set("synthetic", "true");
    const search = params.toString();
    const hash = search ? `#/alerts?${search}` : "#/alerts";
    if (fingerprint) history.replaceState(null, "", hash);
    else location.hash = hash;
    setAddress(location.hash);
  }

  let view;
  switch (path) {
    case "/alerts":
      view = html`<${Alerts} key=${JSON.stringify([team, group])} team=${team}
        groupKey=${group} receiverKey=${receiver} fingerprint=${fingerprint} onInspect=${inspect}
        individual=${query.get("view") === "individual"}
        filter=${query.get("filter") ?? ""}
        node=${node}
        silenced=${query.get("silenced") === "true"}
        inhibited=${query.get("inhibited") === "true"}
        synthetic=${query.get("synthetic") === "true"}
        onApply=${showAlerts}
      />`;
      break;
    case "/routing":
      view = html`<${Routing} team=${team} node=${node} fingerprint=${fingerprint}
        synthetic=${query.get("synthetic") === "true"} />`;
      break;
    case "/teams":
      view = html`<${Teams} synthetic=${query.get("synthetic") === "true"} />`;
      break;
    case "/canary":
      view = html`<${Canary} />`;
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
    <header class="sidebar">
      <a class="brand" href="#/alerts"><span><${Icon} name="pulse" size=${24} /></span>Alertmanager</a>
      <nav class="site-nav" aria-label="Main">
        <h2>Workspace</h2>
        ${nav.map(([route, label, icon]) => html`
          <a key=${route} href=${"#" + route + (route === "/teams" ? "" : teamSearch)} aria-current=${section === route ? "page" : null}>
            <${Icon} name=${icon} />${label}
          </a>`)}
      </nav>
      <nav class="team-nav" aria-label="Teams">
        <h2>${scoped ? "Team shortcuts" : "Alerts by team"}</h2>
        ${["", ...(teams.data ?? []), "shared"].map(id => html`
          <a key=${id} href=${teamLink(id)} aria-current=${scoped && team === id ? "true" : null}>
            ${id ? html`<${TeamMark} team=${id} />` : html`<${Icon} name="teams" />`}
            ${id === "shared" ? "General fallback" : id || "All teams"}
          </a>`)}
      </nav>
      <div class="sidebar-footer">
        ${login && html`<a href=${"./oauth2/start?rd=" + encodeURIComponent(location.pathname + location.hash)}><${Icon} name="login" />Sign in</a>`}
        ${user && html`<a title=${user} href=${"./oauth2/sign_out?rd=" + encodeURIComponent(location.pathname)}><${Icon} name="login" />Sign out <span>${user}</span></a>`}
        <button type="button" aria-label=${dark ? "Light mode" : "Dark mode"} onClick=${() => {
          setDark(!dark);
          try { localStorage.setItem("alertmanager.theme", dark ? "light" : "dark"); } catch { /* Session only. */ }
        }}><${Icon} name=${dark ? "sun" : "moon"} /><span>${dark ? "Light mode" : "Dark mode"}</span></button>
      </div>
    </header>
    <${TeamScope.Provider} value=${{ ...teams, team, onChange: next => { location.hash = teamLink(next); } }}>
      <main id="main-content" tabindex="-1">${view}</main>
    </${TeamScope.Provider}>
  `;
}

render(html`<${App} />`, document.getElementById("app"));
