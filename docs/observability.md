# Auditing alert grouping and delivery

## What operators can verify today

Start with an alert's labels, the approximate arrival time and the deployment that handled it. Check the active configuration before trying to reproduce a decision. A reload can retain an older version of one team's routing tree.

| Question | Evidence | Limit |
|---|---|---|
| Which routes would match now? | [Dry run](modules/api.md#previewing-alerts) against the server, or `amtool config routes test` against files | The files on disk can differ from the running configuration. Neither tool reconstructs an earlier decision. |
| Which groups currently contain this alert? | `GET /api/v2/alerts/groups`, optionally filtered by `team` and `node` | The API shows firing members. Ended alerts can remain in dispatcher state while awaiting a flush. |
| Why is it suppressed now? | The member's `status.silencedBy`, `inhibitedBy` and `mutedBy` in each group | A status snapshot can change before the next flush. Time windows depend on the route. |
| Did the queue accept a publication? | Check the acknowledgement counter and match the queue event by `epoch`, `sequence`, `groupKey` and fingerprints | A counter alone cannot identify a particular group. |
| Did the destination receive the event? | Correlate the event ID with consumer logs and final receipt | Alertmanager stops at queue acknowledgement. External modules must report delivery. |

Use `GET /api/v2/status` to check `config.teams` and `config.rejectedReloadErrors`. For each result in the dry-run response, compare its `fingerprint` and each `groupKey` with the live members. Check `selectorErrors` even if the fallback matched. For example, two critical checkout alerts with different instances and the same alert name and cluster should appear together on three routes in the [example configuration](../examples/alertmanager.yml). Changing the cluster should split each of those groups. Two routes specify `#incidents` and produce independent queue events.

Allow for `group_wait` on new groups, `group_interval` on existing groups and `repeat_interval` on unchanged firing sets. A group can flush without sending anything. Its members might be suppressed, already reported or resolved before the first flush.

### Current signals

Scrape `GET /metrics`. See the [metric definitions](modules/server.md#metrics) and the [implementation](../src/metrics/mod.rs).

| Signal | Interpretation |
|---|---|
| `alertmanager_alerts_received_total{status}` and `alertmanager_alerts_invalid_total` | The first counts valid HTTP entries in accepted batches, including refreshes and replays. The second counts invalid entries during validation. |
| `alertmanager_alert_batches_rejected_total{reason}` | Whole HTTP submissions refused for unreadable or malformed input, shutdown or routing failure. Per-entry validation errors appear only in the invalid entry count. Dry runs affect neither count. |
| `alertmanager_alerts{state}` and `alertmanager_silences{state}` | Current firing and silence counts. Alert state covers silences and inhibition. Check route-specific time muting in the group API. |
| `alertmanager_dispatcher_aggregation_groups` | Current dispatcher groups across all teams, including any awaiting resolution cleanup. |
| `alertmanager_group_size` | Members at the start of each group flush, before suppression, including resolved members. Frequently flushed groups contribute more samples. |
| `alertmanager_group_flushes_total{outcome}` | One outcome per started notifier flush. See the outcome definitions below. |
| `alertmanager_notifications_total{team,node}` | Queue publish calls started, including retries |
| `alertmanager_notifications_acknowledged_total{team,node}` | Accepted publications, including intentional repeats. The event may still be waiting in memory. |
| `alertmanager_notifications_failed_total{team,node}` | Unsuccessful or cancelled queue attempts. The event stays pending. |
| `alertmanager_notifications_truncated_total{team,node}` | Confirmed outbox commits that omitted member details to fit the byte budget. |
| `alertmanager_notification_alerts_truncated_total{team,node}` | Total members omitted across those commits. |
| `alertmanager_notifications_too_large_total{team,node}` | Subset of failed attempts rejected for record or batch size. Each failed retry counts again. |
| `alertmanager_outbox_pending` | Committed events awaiting acknowledgement or local removal, including in-flight events |
| `alertmanager_outbox_oldest_age_seconds` | Age of the oldest pending group head since its decision, zero when empty |
| `alertmanager_outbox_retries_total` | Additional queue attempts in this process. The first attempt after restart counts as a fresh attempt. |
| `alertmanager_outbox_storage_failures_total` | Publisher failures reading or removing outbox events |
| `alertmanager_notification_latency_seconds` | Time spent publishing, excluding downstream processing |
| `alertmanager_team_silences` | Stored silences by configured team (including `shared`) and state. Removed teams disappear from this gauge but their records remain in `alertmanager_silences` until purged. |
| `alertmanager_selector_errors_total` | Runtime failures of route, silence or inhibition selectors. Cached route and source matches skip evaluation, so a refresh can add no errors even for invalid labels. |
| `alertmanager_config_reload_preflight_duration_seconds` | Exclusive ingestion time spent staging a replacement. Excludes configuration parsing, lock acquisition, the old generation's drain and final activation. |
| `alertmanager_config_last_reload_successful` and `alertmanager_config_last_reload_success_timestamp_seconds` | A partial or rejected reload sets the gauge to zero. The timestamp tracks the last clean load. |

### Interpreting flush outcomes

- `firing` and `resolved` count confirmed local outbox commits. An event containing both statuses counts once as firing. A queue retry does not trigger another flush.
- `history_only` covers a confirmed history update without an event, including muted retirements and deadline renewals.
- `suppressed` means all members were muted and no write was needed. `skipped` covers remaining no-op decisions, including deduplication and resolutions without a known firing.
- `failed` counts errors settling history or committing decisions. `timeout` counts flushes that exceeded the longer of ten seconds and the group interval. `interrupted` counts other dropped notifier futures, including cancellation after the reload or shutdown grace period. A transaction already submitted can still complete after cancellation. Use the outbox and event IDs to investigate ambiguous outcomes.

### Updating dashboards

Remove `alertmanager_dispatcher_aggregation_group_limit` and the `group_limit` and `history` reasons for rejected batches. Monitor live group count alongside process memory.

Remove the constant `integration="queue"` label from queue counters and the latency histogram. Replace `alertmanager_outbox_commit_failures_total` with `alertmanager_group_flushes_total{outcome=~"failed|timeout"}`. Counters for unchanged nodes survive reload. Removed or renamed nodes leave the scrape at activation. Queue starts and outcomes are attributed independently at observation time. Attempts or completions for absent nodes count under `team="_retired",node="_retired"`, including pending events recovered after restart. A single attempt can span a rename.

### Checks for operators

Identify rejected batches by reason before missed refreshes cause unintended resolutions.

```promql
sum by (reason) (increase(alertmanager_alert_batches_rejected_total[10m])) > 0
```

Check for a local decision failure even if the queue is healthy.

```promql
increase(alertmanager_group_flushes_total{outcome=~"failed|timeout"}[10m]) > 0
```

Monitor free space on the data volume. A growing backlog and increasing oldest age indicate a stalled publisher or slow queue. Pending events have no expiry. Investigate transaction errors even when the backlog is empty because new decisions may be failing before they reach the outbox. Avoid deleting the state file during recovery.

A useful first check in Prometheus is to look for nodes with recent publication failures.

```promql
sum by (team, node) (increase(alertmanager_notifications_failed_total[10m])) > 0
```

Check for truncated notifications even when all queue attempts succeed. The notifier increments truncation counters once after observing a successful outbox commit. Publication retries and replays do not increment them. Cancellation or a crash before the notifier observes the commit can leave a gap.

```promql
sum by (team, node) (increase(alertmanager_notifications_truncated_total[10m])) > 0
```

Find routes where a size limit blocked publication.

```promql
sum by (team, node) (increase(alertmanager_notifications_too_large_total[10m])) > 0
```

Check the `Kafka delivery failed` log entries for the affected team and node. Use `epoch` and `sequence` to identify retries of the same snapshot. Compare `payload_bytes` and `key_bytes` with the producer and topic limits, allowing for Kafka framing. An oversized event keeps its place at the head of its group. Later events for that group wait, even resolutions. Other groups can still publish.

Inspect selector errors separately. The fallback uses `team="shared"`. Map values do not appear in metric labels. One submission can fan out to several groups, and one delivery can contain many alerts. There is no expected one-to-one ratio.

The [notification log](modules/notify.md#decision) in redb holds the latest state for deduplication and resolution delivery. Entries change and expire. It cannot reconstruct each attempt, group membership change or suppression decision. Alert ingestion itself is in memory.

### Continuous delivery check in kind

The [canary](../deploy/kind/README.md#continuous-delivery-check) submits synthetic alerts directly to the ingestion API and checks basic delivery, grouping, deduplication, multi-team routing and partial resolution in Kafka. Its UI and JSON results work independently of Prometheus. Compare the total time with the time after the dispatcher's flush to distinguish grouping delays from publication and consumption delays.
- `alertmanager_canary_healthy` is 1 when every scenario has a successful latest completed check, schedules are current and the consumer has no reported error.
- `alertmanager_canary_last_success_timestamp_seconds` reports the oldest of the scenarios’ latest successes, or zero until every scenario has passed.
- `alertmanager_canary_scenario_healthy` and `alertmanager_canary_scenario_last_success_timestamp_seconds` report the individual results by `scenario`. Allow for the five-minute schedule when checking freshness. Monitor scrape availability separately so a missing verifier is visible.

## Proposed additions

### 1. Measure pipeline decisions

Keep metrics independent of receiver transport. Assign each counter to the module that owns the decision. Define the counting unit before adding a label.

| Proposed metric | Count or observation |
|---|---|
| `alertmanager_alerts_routed_total{team,node}` | One published revision per direct route, including cache hits. Keep reload replay separate from new submissions. |
| `alertmanager_groups_created_total{team,node}` and `alertmanager_groups_active{team,node}` | New groups and currently held groups. Count only the incoming generation during drain. |
| `alertmanager_group_flush_delay_seconds` | Lateness relative to the scheduled deadline. Use a monotonic clock for durations. |
| `alertmanager_members_suppressed_total{reason}` | Per-member suppression counts to explain partial suppression within a group. |
| `alertmanager_notifications_succeeded_total{integration,team,node}` | External consumer metric for final destination acceptance. Track subsequent persistence failures independently. |
| `alertmanager_notification_retries_total{integration,team,node}` and `alertmanager_notification_log_write_failures_total{operation}` | Break down retries by publishing node and failed writes by operation. |

Use configured owners and node names for routing metrics and `shared` for the fallback. Keep outcome and reason values finite. Budget series for configuration churn and remove obsolete series after old generations drain. Avoid combining every dimension on histograms. Fingerprints, group keys, arbitrary labels, URLs, exception text and trace IDs belong outside metric labels. Keep dry runs separate from real traffic.

### 2. Record lifecycle events and traces

Introduce a small, transport-independent event interface. Emit structured JSON to the deployment's logging system first. Let the pipeline publish immutable events after state changes and outside group locks. Use a bounded queue, count dropped events and surface exporter failures. Best-effort logging can leave gaps. If guaranteed historical reconstruction becomes a requirement, specify durable event storage and its failure policy separately.

| Event | What to retain |
|---|---|
| Submission accepted or rejected | Timestamp, instance and process start ID, request ID, configuration generation, fingerprint where available, assigned revision and outcome |
| Route selected and group joined, updated or left | Fingerprint and revision, team, node, group identifier and receiver map keys |
| Flush started and member classified | Flush ID, scheduled and actual time, member revisions, firing or resolved state, suppression reasons and relevant silence or source IDs |
| Delivery skipped, attempted, acknowledged, failed or cancelled | Flush ID, integration ID, logical delivery ID shared by retries, attempt number, outcome, duration and response status where available |
| History recorded or pending | Delivery ID when applicable, record version, write outcome and subsequent recovery |
| Configuration changed | Generation, activation time and applied, retained, skipped and removed teams |

A fingerprint identifies labels across refreshes. Revisions are local to a process. One revision can reach multiple teams and a flush can combine many requests. Use trace spans for ingestion, planning, publication, flush and delivery attempts. Link a flush to contributing requests using IDs or span links. Close the ingestion span when the request completes. Preserve explicit event links even when traces are sampled.

Default to identifiers and bounded reasons. A raw group key includes a node name and may include sensitive label values. Use a consistent digest for correlation when those values are sensitive. Exclude credentials, destination URLs, annotations and full payloads by default. Configure retention, access and sampling per deployment. Show dropped events or sampling gaps in any history view.

### 3. Extend canary coverage

For production, run the verifier outside Alertmanager's failure domain and check the final destination beyond Kafka.

Submit canary alerts through the normal ingestion endpoint. Keep expected routes, members and deadlines in a fixture reviewed independently of the router. Both the dry-run API and offline CLI share the production router. Comparing them can identify configuration drift, but a shared routing bug could make both agree on an incorrect result.

1. Extend the grouping check with a third alert that differs on a grouping label. Verify that it reaches a separate group.
2. Exercise an unmatched alert, a suppressed alert and recovery after suppression. Use an isolated deployment for fallback or suppression tests that could reach real recipients.
3. Keep an unchanged alert firing long enough to verify the repeat interval and resolve it after the repeat.
4. Record receipt time at the destination. Set deadlines from group timing and a defined delivery allowance. Track missing, late, duplicate and unexpected payloads separately.
5. Alert through an independent channel on missed deadlines, a stale canary heartbeat or a failed recorder. A broken notification service cannot reliably report its own failure.

### 4. Operations and rollout

- **First** add per-member suppression counts. Test counter semantics against actual recorded deliveries, including retries, suppression, failed history writes and reloads.
- **Next** export lifecycle events and traces. Build dashboards for rejected batches, selector errors, group growth, overdue flushes, queue latency, failures and canary freshness. Set alert thresholds from measured traffic and delivery objectives.
- **Then** add a searchable timeline by fingerprint, group, team or node. Show the active generation, membership changes, next scheduled flush, suppression decisions, delivery attempts and acknowledgements. Distinguish live state from historical evidence and indicate incomplete coverage.
