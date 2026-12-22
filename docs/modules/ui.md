# UI

## Responsibility

A web page for investigating alerts, exploring and testing routes, and managing silences. It uses only the public HTTP API.

See the [UI roadmap](../ui-roadmap.md) for proposed improvements and their backend dependencies.

## Interface

The server serves the UI at `/` and its files under `/ui/`. Views are addressed by URL fragment, so links can be shared and no server routes are needed.

| Address | View |
|---|---|
| `#/alerts?team=...&filter=...&limit=20&node=...&silenced=...&inhibited=...&synthetic=true` | Alert groups including synthetic alerts |
| `#/alerts?view=individual&team=...` | One row per alert fingerprint and all matching routes |
| `#/alerts?alert=...` | Investigation drawer for a fingerprint in the current results |
| `#/alerts?team=...&node=...&group=...` | One expanded group selected by its exact group key |
| `#/alerts?team=...&receiver=...` | Groups with the exact receiver key in that team |
| `#/teams` | Team overview, including idle teams and the general fallback |
| `#/teams?team=...&synthetic=true` | One expanded team with synthetic alerts included in the overview |
| `#/routing?team=...&node=...` | Effective routing tree and current groups for a qualified node |
| `#/routing?alert=...` | Routing tester prefilled from a visible alert fingerprint |
| `#/canary` | Recent firing and resolution checks in the [kind deployment](../../deploy/kind/README.md#continuous-delivery-check) |
| `#/silences?team=...&state=...` | Silences with the state `active` (default), `pending` or `expired` |
| `#/silences/new?team=...&selector=...` | New silence, optionally with a selector |
| `#/silences/<id>` | One silence |
| `#/silences/<id>/edit` | Change a silence |
| `#/status?team=...` | Version, start time, redacted configuration and team reload outcomes |

An empty fragment opens `#/alerts`. An unknown one shows "Not found" with a link to the alerts.

## Interactions

- Calls [api](api.md) on the same origin with relative URLs.
- [server](server.md) embeds the folder `ui/` in the binary.

## Behavior

### Technology

Plain HTML, CSS and JavaScript modules, with bundled Preact and HTM. Teams and Routing read effective destination trees from `/api/v2/status?format=routes`. The optional `team` filter scopes those trees. The default status response keeps the operator-facing YAML. There is no frontend build step, and Node.js is not needed. The page loads nothing from other servers.

`app.js` handles navigation and `api.js` handles requests. Pages live in `views/` and share the team picker in `components/team-select.js`. The modules `routes.js`, `time.js`, `duration.js` and `selector.js` provide links, timestamp display, duration arithmetic and selector construction.

### Team selection

Use the team shortcuts in the desktop sidebar or the team picker on Alerts, Silences, Routing and Status. The selection travels in the URL and stays active when switching between those views. Canary shows all scenarios. Its team shortcuts open Alerts. All teams is the default. General fallback selects unmatched groups on Alerts and the general configuration on Status. The picker lists all teams, including retained teams and teams with no firing alerts. Guests can browse every view and choose **Sign in** to manage silences. The UI refreshes permissions from `GET /api/v2/access` and shows silence actions for owners and admins. The creation form lists only writable teams. Permission refreshes preserve drafts and expanded groups for the same user. Temporary access errors pause writes until the next successful refresh.

The Routing node picker uses `GET /api/v2/routes` with the selected team. All nodes shows groups from the whole team and is restored whenever the team changes. A single node shows only direct groups, excluding descendants. The URL stores the qualified node name. All teams shows qualified names in the picker to distinguish identically named nodes.

A team selection limits the alert groups and their totals to that routing tree. Status shows the effective tree, each node’s receiver map and referenced time intervals. All teams lists applied, retained, skipped and removed teams. A rejected reload shows a separate warning above the active configuration. The latest errors replace older diagnostics on screen. A filtered view links to the full error list. The next accepted reload clears the warning. If the selected team returns HTTP 404, Status clears its cached configuration. A transient refresh failure leaves the last known configuration visible with a stale label.

### Teams

Open **Teams** to compare firing alerts, critical alerts, active silences and reload status across teams. Search by team ID or owner group. Expand a row to see all its routing nodes, including idle ones. Team roots supply defaults and are excluded from the node list. The general fallback has its own row and is excluded from the loaded team count.

- Firing counts include suppressed alerts. A fingerprint counts once per matching team and once overall. **Show synthetic** includes canary traffic. Searching narrows the rows and keeps the overall totals visible.
- Select a count to open the matching alerts or active silences. A node opens its groups. Selecting a receiver opens all groups in that team with the same receiver key. The configuration badge links to the team's effective configuration.
- Owner groups come from the current configuration. **Your access** comes from the server's permission check. Only users with write access see **New silence**. A retained team uses its previous configuration. The reload notice links to diagnostics for skipped teams and rejected reloads.
- The page shares the workspace's team and access requests and fetches group totals, active silences and status once per refresh. The timestamp reflects the oldest successful data refresh. Missing counts appear as a dash.

### Routing

Open **Routing** or expand a team in **Teams** and choose **Explore routing**. The node picker uses `GET /api/v2/routes`. The tree uses the effective YAML from Status to show nested branches in configuration order, including idle nodes. Team roots supply defaults. The general fallback receives an alert only when no team matches.

Select a node to inspect its CEL selector, sibling matching behavior, grouping keys, timers, time intervals and receivers. Counts include suppressed groups assigned directly to that node. **Show synthetic** includes canaries. Select a group to open its members in Alerts.

Choose **Test routing** and paste a JSON object of label names and string values, such as `{"alertname":"ApiDown","severity":"critical"}`. You can also select an existing alert or open **Test routing** from the [investigation drawer](#investigating-an-alert). The drawer link carries the fingerprint. Edited labels stay in the form.

**Run test** submits one alert to the [dry-run endpoint](api.md#previewing-alerts). It evaluates **all teams**, even when the tree shows one team. Each prediction links to the matching node and shows its group key, grouping labels and receivers. A selector error counts as a failed match and can appear alongside a fallback prediction. Testing never ingests an alert and cannot confirm suppression, deduplication or delivery.

### Alerts

- **Alert groups** groups alerts by routing node and group key. **Individual alerts** shows each fingerprint once. Expand a row to compare receivers, suppression and silence actions across routes. Each view requests a page of up to 100 rows. The critical total counts distinct fingerprints with critical severity.
- Search the current results by label, annotation, fingerprint, team, node or receiver. A route match includes all its visible members. The server searches and sorts all matching rows before pagination. Counts cover the full selection. Use **Next** and **Previous** to change pages.
- Severity badges use distinct nonempty `severity` values from the displayed alerts. `critical` is red, `warning` is amber and `info` is blue. An alert without the label adds no badge.
- Groups show team ownership or general fallback, labels, routing node, its receiver map entries, alert count, severity, age and suppression. Narrow screens use collapsible filters. Opening one loads up to 50 members per page with labels, annotations, start time, source link and state. Suppressed alerts name their silences as links, the inhibiting alert, or the time interval.
- A text field has the CEL filter. It is applied with Enter or a button and kept in the address. An error from the server appears under the field, and the previous results stay visible.
- Clicking a label adds a condition to the filter: `labels.name == "value"`, joined with `&&`. An existing filter is put in parentheses if it contains `||` or `?`. Names that are not plain identifiers, or are reserved in CEL, use `labels["name"]`. Values are quoted with `JSON.stringify`.
- Silenced and inhibited alerts are hidden at first and can be shown with two checkboxes.
- **Show synthetic** includes alerts labeled `synthetic="true"` in the list and totals. **Hide synthetic** restores the default. The UI passes `synthetic=false` when the toggle is off.
- "Silence" on a group or an alert opens a new silence with the group’s team and a selector for its labels. For a group without labels, it starts empty.
- The list is loaded again every 30 seconds while the page is visible. Opened groups stay open by `groupKey`. The UI shows the last successful refresh time and marks retained results as stale when the query changes or a refresh fails.

### Investigating an alert

Choose an individual alert or click a member’s name in an expanded group. **Overview** shows annotations, labels, start and update times, fingerprint and source. Copy the fingerprint, CEL selector or link, or click a label to add it to the list filter.

**Routing** shows one card per matching route. Each card has its own receivers, group labels, group key, suppression reasons and links to applicable silences. **View group** opens that group with suppressed members included. **Create silence** opens a draft for the route’s team when the current user can manage it.

The drawer starts with the list’s filtered results. **Show all routes** requests a separate snapshot of firing groups across teams, including silenced and inhibited alerts. The request selects the exact fingerprint. **Use list filters** returns to the original scope. The drawer shows current state only. A route match alone cannot confirm notification delivery.

Use the arrows to move between distinct fingerprints in list order. Close with Escape or the close button to return to the original row. Browser Back also closes a drawer opened from the list. The link preserves the fingerprint and URL filters. Local search and sort remain in the current page. If a refresh removes the selected alert, the drawer reports that it is no longer visible.

### Canary

The delivery panel refreshes every five seconds. Each scenario shows its recent cycles in chronological order, with the newest on the right. Expand a row to compare expected and observed notifications. **View synthetic alerts** shows current synthetic alerts across teams, including both routes for the multi-team check.

### Silences

- Search within the selected state by team, selector, creator, comment or ID. **View matching alerts** opens Individual alerts with the silence’s team and selector applied, including silenced and inhibited alerts.
- The list can be filtered by team and shows team, selector, creator, comment, and start and end time. Edit allows changing the end time or duration and comment. Copy to new silence opens a separate draft with the same selector and comment. Ending asks for confirmation. Expired silences have "Create again" instead, which opens a new silence with the same selector and comment.
- The form requires an owner. If still writable, copying preselects the original owner, which is editable in the new draft. The form also has selector, start, duration or end, creator and comment. The default is now, for 2 hours. Changing the duration changes the end, and the reverse. With Dex the server supplies the creator from the signed-in identity. Only standalone mode remembers a manually entered creator in local storage.
- Only clicking "Preview matches" requests current matches using `GET /api/v2/alerts?team=...&filter=...&limit=20`. Changing the team or selector cancels any pending preview and clears the previous results. It shows the number and the first 20 alerts, or the selector error. Saving does not require a preview.
- Errors while saving are shown in the form, and the input is kept. After saving, the silence with the returned ID is shown.

### General

- Times are shown in the browser's time zone, with the UTC time as a tooltip.
- While loading, and if the server cannot be reached, the view says so. Automatic reloading continues and recovers by itself.
- All data is inserted as text. Links from alerts are active only if they start with `http://` or `https://`, and have `rel="noopener noreferrer"`.
- The server sends `Content-Security-Policy: default-src 'self'; frame-ancestors 'none'` for the UI.
- The page works with a keyboard and on narrow screens. The theme defaults to the system preference. The theme button saves a light or dark override in browser storage when available.
