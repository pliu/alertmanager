# Notify

## Responsibility

Handles one flush of a group. It removes muted alerts, decides for each webhook whether something new must be sent, delivers it with retries and records the result.

## Interface

```rust
pub struct Notifier; // implements dispatch::Flusher
impl Notifier {
    pub fn new(
        config: Arc<Config>,
        silences: Arc<Silences>,
        inhibitor: Arc<Inhibitor>,
        store: Arc<dyn NotificationLog>,
        clock: Arc<dyn Clock>,
        external_url: Url,
        retention: Duration,
    ) -> Result<Notifier, NotifyError>;
}

/// Names of the intervals that mute this route now. Also used by the API.
pub fn muted_by_time(route: &Route, now: DateTime<Utc>) -> Vec<String>;

pub enum Decision {
    Skip,
    /// Nothing to send, but these alerts are no longer firing.
    RecordOnly { firing: BTreeSet<Fingerprint> },
    Send { alerts: Vec<Arc<Alert>>, firing: BTreeSet<Fingerprint> },
}
/// A pure function, so that the rules can be tested alone.
pub fn decide(input: DecideInput) -> Decision;
pub struct DecideInput<'a> {
    pub entry: Option<&'a NotificationEntry>,
    pub firing: &'a [Arc<Alert>],         // not muted
    pub resolved: &'a [Arc<Alert>],       // not muted
    pub muted_resolved: &'a [Arc<Alert>],
    pub send_resolved: bool,
    pub repeat_interval: Duration,
    pub now: DateTime<Utc>,
}

/// Returned if any webhook of the receiver failed.
pub struct FlushError { pub failures: Vec<(String, String)> } // integration, reason
```

### Webhook message

The message is a `POST` with `Content-Type: application/json` and `User-Agent: alertmanager-rs/<version>`. Its format is version 4 of the original webhook, so existing receivers work.

```json
{
  "version": "4",
  "groupKey": "{}:{alertname=\"Down\"}",
  "truncatedAlerts": 0,
  "status": "firing",
  "receiver": "db",
  "groupLabels": { "alertname": "Down" },
  "commonLabels": { "alertname": "Down", "cluster": "a" },
  "commonAnnotations": {},
  "externalURL": "http://alertmanager.internal:9093",
  "alerts": [
    {
      "status": "firing",
      "labels": { "alertname": "Down", "cluster": "a", "node": "n1" },
      "annotations": { "summary": "n1 is down" },
      "startsAt": "2026-01-01T10:00:00.000Z",
      "endsAt": "0001-01-01T00:00:00Z",
      "generatorURL": "http://prometheus.internal/graph",
      "fingerprint": "a1b2c3d4e5f60718"
    }
  ]
}
```

- The top-level `status` is `firing` if any alert in the message is firing, otherwise `resolved`.
- `endsAt` of a firing alert is always the zero time shown above.
- Common labels and annotations are those with the same value in all alerts.
- Each webhook includes all alerts selected for that receiver in start-time order, with fingerprint as the tiebreaker. Status and common fields reflect the entire payload. The version 4 field `truncatedAlerts` is always zero.
- `externalURL` has no trailing path slash.

## Interactions

- Called by `dispatch` for every flush.
- Asks [silences](silences.md) and [inhibition](inhibition.md) about each alert.
- Reads and writes the notification log in [store](store.md). The key has the group key, the receiver name and a stable integration identifier. It uses a digest of the configured URL or file path plus an ordinal among duplicates. This preserves independent deliveries when the receiver list changes order. The configuration compiler prepares the client and integration ID once. File identities use normalized absolute paths without following symlinks. For an unchanged declaration, the previous path digest remains readable on upgrade. Positional slots from before team routing are ignored.

## Behavior

### Steps of a flush

```mermaid
flowchart TD
  A[Flush] --> B[Split by firing and resolved]
  B --> C{Muted by time?}
  C -- yes --> D[All alerts are muted]
  C -- no --> E[Check silences and inhibition]
  D --> F[Decide for each webhook]
  E --> F
  F -- Skip --> G[Done]
  F -- RecordOnly --> H[Update log]
  F -- Send --> I[Deliver with retries]
  I -- ok --> H
  I -- failed --> J[Error]
  H --> G
```

A route is muted by time if any of its `mute_time_intervals` contains `now`, or if it has `active_time_intervals` and none of them contains `now`. In the second case, the result lists the names of all active intervals.

The webhooks of a receiver are handled concurrently and independently. The flush succeeds if none of them fails. A receiver without webhooks always succeeds.

### Decision

Each successful delivery records a SHA-256 digest of the URL used by that attempt. The notifier checks the current destination, including changes to `url_file`, before using history from the same receiver and integration. For a firing group, the notifier can skip an unchanged file-backed destination using a separately bounded lookup. When a delivery is needed, it reads the file again after obtaining a send permit. The same URL is used for the final decision and request. Retries reread rotating files and recalculate the payload. A different destination starts with empty history for delivery. When only resolutions remain, remove the ended fingerprints from the old entry without notifying the new endpoint. Disabled or muted resolutions need no URL read. A legacy record without a digest still counts for resolutions and triggers an early refresh for firing alerts.

`known` contains members of `entry.firing` whose individual recovery deadlines have yet to pass. It is empty when there is no entry or `now >= entry.expires_at`, even if physical cleanup is pending. Retirement uses the same membership rule so it cannot revive an expired sibling. `ended` is the set of alerts in `known` that are now resolved, muted or not. The first matching row applies:

| Condition | Decision |
|---|---|
| A firing alert is missing from `known` or the entry predates destination digests | Send |
| `send_resolved` is true and a resolved alert that is not muted is in `known` | Send |
| There are firing alerts, and `notified_at + repeat_interval <= now` | Send |
| `ended` is not empty | RecordOnly with `known` minus `ended` |
| Otherwise | Skip |

`Send` contains all firing alerts that are not muted. If `send_resolved` is true, it also contains the resolved alerts that are not muted and are in `known`. For observed alerts, the recorded set reflects the firing alerts in the payload. After restart a group may be incomplete. Keep previously reported members missing from the flush eligible for resolution at the same destination until their original history expiry. Sending or retiring another member cannot extend that deadline. A replayed member follows the normal rules.

Consequences:

- An alert that fires and resolves before it was ever notified causes no message.
- An alert that resolves while muted is never reported as resolved, like in the original. It is still removed from the log, so it notifies again if it fires later.
- If a silence ends while an alert is still firing, the alert is sent at the next flush if a notification without it was sent in the meantime. Otherwise, it is sent when the repeat interval is over.
- The repeat interval is checked only at flushes, so it is in effect rounded up to the next `group_interval`.

### Recording

After a delivery, `notified_at` is the flush's `now`. `RecordOnly` keeps the old `notified_at`. In both cases, `expires_at` starts at the later of flush and write time plus the longer of the retention time and twice the repeat interval.

If delivery succeeds but recording fails, the webhook counts as failed. A shared in-memory map retains the latest acknowledgement across retries and reloads. The next flush uses that state and retries persistence or supersedes it with a later delivery. A process crash can still lose an acknowledgement that has yet to reach disk.

Muted and disabled resolutions are retired before destination lookup, even when other members keep firing.

### Delivery

| Result of an attempt | Action |
|---|---|
| Status 2xx | Success |
| Status 429 or 5xx, timeout, connection or TLS error | Try again |
| Any other status, including redirects | Fail at once |
| A URL or credential file is unreadable, the URL is invalid, or a rotating authorization token is empty or malformed | Try again |

The wait before a retry starts at 500 ms, doubles up to 30 s, and varies randomly by up to 20 percent. Retries continue until the flush is cancelled by its time limit. A webhook that failed is tried again at the group's next flush, with the then current alerts.

A failed or cancelled webhook does not affect the others. Their results are recorded as soon as they succeed, not at the end of the flush.

There is one HTTP client per webhook, made with the pipeline. It does not follow redirects and honors the usual proxy environment variables. The client discards response bodies. A shared semaphore bounds active attempts to `global.max_concurrent_webhooks`. A retry releases its permit before backoff.
