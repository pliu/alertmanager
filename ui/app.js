import { html, render, useLayoutEffect, useState } from "./vendor/htm-preact.js";
import { Alerts } from "./views/alerts.js";
import { SilenceForm } from "./views/silence-form.js";
import { Silence, Silences, silenceAddress } from "./views/silences.js";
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
  const silenceRoute = /^\/silences\/([^/]+)(\/edit)?$/.exec(path);

  function showSilence(id) {
    location.hash = silenceAddress(id);
    setAddress(location.hash);
  }

  function showAlerts({ filter, receiver, silenced, inhibited }) {
    const params = new URLSearchParams();
    if (filter.trim()) params.set("filter", filter);
    if (receiver) params.set("receiver", receiver);
    if (silenced) params.set("silenced", "true");
    if (inhibited) params.set("inhibited", "true");
    const search = params.toString();
    location.hash = search ? `/alerts?${search}` : "/alerts";
    setAddress(location.hash);
  }

  let view;
  switch (path) {
    case "/alerts":
      view = html`<${Alerts}
        filter=${query.get("filter") ?? ""}
        receiver=${query.get("receiver") ?? ""}
        silenced=${query.get("silenced") === "true"}
        inhibited=${query.get("inhibited") === "true"}
        onApply=${showAlerts}
      />`;
      break;
    case "/status":
      view = html`<${Status} />`;
      break;
    case "/silences":
      view = html`<${Silences} state=${query.get("state")} />`;
      break;
    case "/silences/new":
      view = html`<${SilenceForm} key=${fragment} selector=${query.get("selector") ?? ""}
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
          <a href="#/alerts" aria-current=${path === "/alerts" ? "page" : null}>Alerts</a>
          <a href="#/silences" aria-current=${path === "/silences" || path.startsWith("/silences/") ? "page" : null}>Silences</a>
          <a href="#/status" aria-current=${path === "/status" ? "page" : null}>Status</a>
        </nav>
      </div>
    </header>
    <main id="main-content" class="shell" tabindex="-1">${view}</main>
  `;
}

render(html`<${App} />`, document.getElementById("app"));
