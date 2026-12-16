# Auditing alert grouping and delivery

## What operators can verify today

Start with an alert's labels, the approximate arrival time and the deployment that handled it. Check the active configuration before trying to reproduce a decision. A reload can retain an older version of one team's routing tree.

| Question | Evidence | Limit |
|---|---|---|
| Which routes would match now? | [Dry run](modules/api.md#previewing-alerts) against the server, or `amtool config routes test` against files | The files on disk can differ from the running configuration. Neither tool reconstructs an earlier decision. |
| Which groups currently contain this alert? | `GET /api/v2/alerts/groups`, optionally filtered by `team` and `node` | The API shows firing members. Ended alerts can remain in dispatcher state while awaiting a flush. |
| Why is it suppressed now? | The member's `status.silencedBy`, `inhibitedBy` and `mutedBy` in each group | A status snapshot can change before the next flush. Time windows depend on the route. |
| Did delivery fail? | Receiver metrics and warning logs for failed attempts | A retry may succeed. An absence of failures cannot establish that a particular notification was sent. |
| Did the destination receive these members? | Match the recorded receiver payload's `groupKey` and alert fingerprints to the expected set | HTTP 2xx establishes acceptance by the endpoint. Confirm downstream handling with the receiving service. |

Use `GET /api/v2/status` to check `config.teams` and `config.rejectedReloadErrors`. For each result in the dry-run response, compare its `fingerprint` and each `groupKey` with the live members. Check `selectorErrors` even if the fallback matched. For example, two critical checkout alerts with different instances and the same alert name and cluster should appear together on three routes in the [example configuration](../../../examples/alertmanager.yml). Changing the cluster should split each of those groups. Two of the routes share a receiver and still produce independent deliveries.

Allow for `group_wait` on new groups, `group_interval` on existing groups and `repeat_interval` on unchanged firing sets. A group can flush without sending anything. Its members might be suppressed, already reported or resolved before the first flush. A receiver can also have no integrations.

### Current signals

Scrape `GET /metrics`. See the [metric definitions](modules/server.md#metrics) and the [implementation](../../../src/metrics.rs).

| Signal | Interpretation |
|---|---|
| `alertmanager_alerts_received_total{status}` and `alertmanager_alerts_invalid_total` | Valid submissions include refreshes. Invalid entries are counted after successful admission of the valid subset. These counters cannot account for every rejected request. |
| `alertmanager_alerts{state}` and `alertmanager_silences{state}` | Current firing and silence counts. Alert state covers silences and inhibition. Check route-specific time muting in the group API. |
| `alertmanager_dispatcher_aggregation_groups` | Current dispatcher groups across all teams, including any awaiting resolution cleanup. |
| `alertmanager_notifications_total{integration,receiver}` and `alertmanager_notifications_failed_total{integration,receiver}` | Started deliveries and failures including cancellation. Retries share one started delivery. Recording history can fail after remote acceptance. Subtracting these counters cannot establish receipt. |
| `alertmanager_notification_queue_seconds` and `alertmanager_notification_latency_seconds` | Queue waits for contended permits and latency of individual HTTP attempts. Neither measures time from ingestion to acknowledgement. |
| `alertmanager_webhook_url_lookup_errors_total` and `alertmanager_selector_errors_total` | Failed URL lookups, including retries, and runtime failures of route, silence or inhibition selectors. Failures can occur before a delivery starts. |
| `alertmanager_config_last_reload_successful` and `alertmanager_config_last_reload_success_timestamp_seconds` | A partial or rejected reload sets the gauge to zero. The timestamp tracks the last clean load. |

A useful first check in Prometheus is to look for receivers with recent failures.

```promql
sum by (receiver) (increase(alertmanager_notifications_failed_total[10m])) > 0
```

Inspect lookup and selector errors separately. For a shared receiver the delivery series combines multiple teams. One submission can fan out to several groups, and one delivery can contain many alerts. There is no expected one-to-one ratio.

The [notification log](modules/notify.md#decision) in redb holds the latest state for deduplication and resolution delivery. Entries change and expire. It cannot reconstruct each attempt, group membership change or suppression decision. Alert ingestion itself is in memory.

## Proposed additions

The following instruments, event exports, canary service and history view are planned work. Only the routing preview and existing signals above are available today.

### 1. Measure pipeline decisions

Keep metrics independent of receiver transport. Assign each counter to the module that owns the decision. Define the counting unit before adding a label.

| Proposed metric | Count or observation |
|---|---|
| `alertmanager_alerts_rejected_total{reason}` | Valid alert entries refused at admission, by group capacity, reload buffer, shutdown or planning failure. Count malformed request bodies separately because their size in alerts is unknown. |
| `alertmanager_alerts_routed_total{team,node}` | One published revision per direct route, including cache hits. Keep reload replay separate from new submissions. |
| `alertmanager_groups_created_total{team,node}` and `alertmanager_groups_active{team,node}` | New groups and currently held groups. Count only the incoming generation during drain. |
| `alertmanager_group_size` and `alertmanager_group_flush_delay_seconds` | Member count at flush and lateness relative to the scheduled deadline. Use a monotonic clock for durations. |
| `alertmanager_group_flushes_total{outcome}` | Completed, failed or interrupted flushes. A completed flush can contain zero sends. |
| `alertmanager_notifications_skipped_total{reason}` | One decision per group and integration, with a fixed set of reasons such as no eligible members or deduplication. Record per-member suppression separately so a partially muted group can still send. |
| `alertmanager_notifications_succeeded_total{integration,receiver}` | Explicit acknowledgement of a logical delivery by the endpoint. Track subsequent persistence failures independently. |
| `alertmanager_notification_retries_total{integration,receiver}` and `alertmanager_notification_log_write_failures_total{operation}` | Additional attempts and failed writes, including retirement and recovery of pending history. |

Use configured owners and node names for routing metrics and `shared` for the fallback. Keep outcome and reason values finite. Budget series for configuration churn and remove obsolete series after old generations drain. Avoid combining every dimension on histograms. Fingerprints, group keys, arbitrary labels, URLs, exception text and trace IDs belong outside metric labels. Keep dry runs separate from real traffic.

### 2. Record lifecycle events and traces

Introduce a small, transport-independent event interface. Emit structured JSON to the deployment's logging system first. Let the pipeline publish immutable events after state changes and outside group locks. Use a bounded queue, count dropped events and surface exporter failures. Best-effort logging can leave gaps. If guaranteed historical reconstruction becomes a requirement, specify durable event storage and its failure policy separately.

| Event | What to retain |
|---|---|
| Submission accepted or rejected | Timestamp, instance and process start ID, request ID, configuration generation, fingerprint where available, assigned revision and outcome |
| Route selected and group joined, updated or left | Fingerprint and revision, team, node, group identifier and qualified receiver |
| Flush started and member classified | Flush ID, scheduled and actual time, member revisions, firing or resolved state, suppression reasons and relevant silence or source IDs |
| Delivery skipped, attempted, acknowledged, failed or cancelled | Flush ID, integration ID, logical delivery ID shared by retries, attempt number, outcome, duration and response status where available |
| History recorded or pending | Delivery ID when applicable, record version, write outcome and subsequent recovery |
| Configuration changed | Generation, activation time and applied, retained, skipped and removed teams |

A fingerprint identifies labels across refreshes. Revisions are local to a process. One revision can reach multiple teams and a flush can combine many requests. Use trace spans for ingestion, planning, admission, flush and delivery attempts. Link a flush to contributing requests using IDs or span links. Close the ingestion span when the request completes. Preserve explicit event links even when traces are sampled.

Default to identifiers and bounded reasons. A raw group key can include selectors and label values. Use a consistent digest for correlation when those values are sensitive. Exclude credentials, destination URLs, annotations and full payloads by default. Configure retention, access and sampling per deployment. Show dropped events or sampling gaps in any history view.

### 3. Verify delivery from outside the process

Keep the canary code and expected fixtures in this repository so routing changes and coverage can be reviewed together. Deploy the canary outside the Alertmanager process and its failure domain, with independent scheduling and alerting. Start with a scheduled job and an isolated recording destination. Use a continuously running receiver if late deliveries or long repeat windows must be checked between runs.

Submit canary alerts through the normal ingestion endpoint. Keep expected routes, members and deadlines in a fixture reviewed independently of the router. Both the dry-run API and offline CLI share the production router. Comparing them can identify configuration drift, but a shared routing bug could make both agree on an incorrect result.

1. Submit two alerts that should group together and a third that differs on a grouping label. Verify exact group keys, membership and independent team deliveries to a shared receiver.
2. Exercise an unmatched alert, a suppressed alert and recovery after suppression. Use an isolated deployment for fallback or suppression tests that could reach real recipients.
3. Refresh unchanged alerts and assert no extra delivery before the repeat window. Resolve them and verify the expected resolution payloads where enabled.
4. Record receipt time at the destination. Set deadlines from group timing and a defined delivery allowance. Track missing, late, duplicate and unexpected payloads separately.
5. Alert through an independent channel on missed deadlines, a stale canary heartbeat or a failed recorder. A broken notification service cannot reliably report its own failure.

### 4. Operations and rollout

- **First** add decision metrics and a canary. Test counter semantics against actual recorded deliveries, including retries, suppression, failed history writes and reloads.
- **Next** export lifecycle events and traces. Build dashboards for admission rejections, selector errors, group growth, overdue flushes, queue latency, failures and canary freshness. Set alert thresholds from measured traffic and delivery objectives.
- **Then** add a searchable timeline by fingerprint, group, team or receiver. Show the active generation, membership changes, next scheduled flush, suppression decisions, delivery attempts and acknowledgements. Distinguish live state from historical evidence and indicate incomplete coverage.
