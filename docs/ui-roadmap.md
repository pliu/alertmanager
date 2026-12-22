# Alertmanager UI roadmap

The [investigation drawer](modules/ui.md#investigating-an-alert) lets an engineer answer “Why is this alert firing for Platform but silenced for Payments?” without losing their place in the alert list. The remaining proposals build on this workflow.

| Priority | Proposed work | Backend scope |
|---|---|---|
| Implemented | 1. Alert investigation drawer | UI only for current alerts |
| Implemented | 2. [Team overview](modules/ui.md#teams) | UI only using existing APIs |
| P0 | 3. Routing explorer and tester | Existing dry run. A structured tree API may help |
| P0 | 6. Canary health across views | UI only with the canary service configured |
| P0 | 7. Account and permissions | UI only for current identity and permissions |
| P1 | 5. Advanced filters and saved views | UI only for browser-local views |
| P1 | 4. Notification history | Requires a history store and query API |
| P2 | Historical trends | Requires retained, time-indexed data |

## 1. Alert investigation drawer

Open a side panel from an individual alert or a member of an expanded group. Keep the list visible on desktop and use a full-screen panel on narrow screens. Closing it should restore the previous filters, sort order, expanded rows, scroll position and keyboard focus.

**The first version is UI-only.** Reuse the [group response](modules/api.md#returned-alerts-and-groups) and the fingerprint grouping in [alert-rows.js](../ui/alert-rows.js).

- Show labels, annotations, source, fingerprint, start time and last update once per alert.
- List each matching team and routing node with its group labels, receiver map and suppression state. Link silence IDs to their details. Show inhibiting fingerprints and muted time intervals on the affected route.
- Start with routes visible under the current filters. Offer **Show all routes** when the list is scoped. On demand, query `GET /api/v2/alerts/groups` across teams and nodes with suppressed alerts included, then match the exact fingerprint in the browser. Keep the list filters intact.
- Offer copy actions for the fingerprint, CEL selector and permalink. Put the fingerprint in the URL fragment so refresh and browser navigation restore the selection. If the alert disappears, report that it is no longer visible in current results.
- Reuse the existing team-specific silence form and [permission checks](team-routing.md#team-permissions). Show the action only for writable teams.

**Acceptance check.** Route one fingerprint to Payments and Platform. Silence it for Payments only. From the Platform view, open the drawer and show all routes. Payments should link to the silence while Platform remains active. Closing the drawer should return to the same Platform row.

The drawer can show current routing and suppression. Add publication attempts, retries and past decisions once [notification history](#4-notification-history) is available.

## 2. Team overview

Show one row per team and a separate general fallback row. Include idle teams, unique firing alerts, critical alerts, active silences and configuration reload state. Count a fingerprint once per team even when several nodes match. Keep synthetic alerts hidden by default.

Combine the teams, groups, silences and status responses in the browser. Fetch each collection once per refresh to avoid a request per team. Link rows to scoped alerts, silences, routing nodes, receivers and configuration. Show ownership information where available and distinguish it from the current user's write access.

## 3. Routing explorer and tester

Display the selected team's effective route tree, including idle branches. Selecting a node should reveal its CEL selector, grouping keys, timing settings, receiver map and current matching groups.

Use `GET /api/v2/routes` for selectable node names. The hierarchy and settings are available as redacted YAML in `GET /api/v2/status?team=…`. Evaluate a structured API if parsing YAML in the browser would duplicate routing logic.

Let engineers paste labels or start with an existing alert and choose **Test routing**. Use the [dry-run endpoint](modules/api.md#previewing-alerts) to show predicted groups, receivers and selector errors. A dry run cannot verify suppression, deduplication or delivery.

## 4. Notification history

Build a timeline by fingerprint, team and group key. Show when Alertmanager accepted an alert, how it grouped or suppressed it, whether deduplication applied, and when publication succeeded, failed or retried.

A separate Kafka consumer could index published notifications and serve bounded history queries independently of Alertmanager. Kafka records alone cannot explain events that never reached the topic. Capture those decisions and failed attempts through the proposed [lifecycle events](observability.md#2-record-lifecycle-events-and-traces). Distinguish Kafka publication from delivery to an external destination.

Use retained history for P2 trends such as alert volume by team, suppression rates and publication latency.

## 5. Advanced filters and saved views

Add clickable severity and suppression filters, label and value autocomplete, and a visual filter builder alongside CEL. Keep search, sorting and filters in shareable URLs. Save named views in browser storage first. Add a refresh interval picker and pause control with a visible last-update time.

## 6. Canary health across views

Show a labeled health indicator beside Canary and a persistent warning when verification fails. Link directly to the affected scenario. Distinguish failed checks, checks in progress, stale data and deployments without a canary service.

Share one polling loop across views. Use the [existing canary cycles](modules/ui.md#canary) for recent latency charts and scenario diagnostics. Label total latency and time after flush separately. Longer trends need retained samples.

## 7. Account and permissions

Make the current access mode visible even before someone opens the silence form. Use [the access endpoint](modules/api.md#permissions) to distinguish a signed-in user, a guest who can sign in, and standalone mode with authentication disabled. Show writable teams and explain unavailable silence actions. If the permissions check fails temporarily, show that access is uncertain and keep unsaved drafts.
