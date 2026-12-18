# Notification publishing

Alertmanager publishes one event per due group. It copies the matching node’s entire `receivers` map onto that event. An empty map still produces an event. Groups on separate nodes have independent keys and timers even when their maps are identical. The server never contacts delivery destinations.

## Decision

At flush time the notifier evaluates time intervals, silences and inhibition. It compares the remaining alerts with the latest acknowledged firing set for the `groupKey` in the `queue/v1` namespace. This namespace isolates queue history from old webhook records.

- Publish when an eligible firing fingerprint is new, a previously published member resolves, or an unchanged firing set reaches `repeat_interval`. Every publication includes all currently eligible firing members and only the eligible resolutions previously published for the group.
- Skip empty and unchanged sets between repeats. A muted resolution retires the firing fingerprint without publishing it or resetting the last notification time.
- Preserve unreplayed members of a partially rebuilt group after restart until their original expiry. A publication for a sibling does not extend their deadline.
- Keep the latest acknowledged update in memory until redb accepts it. A later flush retries a pending write without republishing an unchanged set. History survives configuration reloads. Its retention is at least twice the repeat interval.

A receiver map edit preserves the group’s publication history and schedule. Accepted events keep their original map. The next publication uses the new map. If the next event is a resolution, a newly added destination may receive it without the earlier firing, and a removed destination will receive no automatic resolution.

## Publishing interface

`App::new` takes an `Arc<dyn NotificationQueue>`. All configuration generations share the publisher. The interface lives in `src/queue` and has one asynchronous operation.

```rust
async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError>;
```

`Ok(())` means the queue accepted the complete event. It transfers responsibility to the queue. Later changes to alerts, silences, routing and configuration cannot cancel or rewrite it. Consumer downtime alone never triggers a new publication. An intentional repeat or a resolution is a new event with a new ID.

A full, unavailable or rejecting queue leaves the group eligible for another attempt at the next group interval. That evaluation uses current state. For example, a firing alert that resolves before any successful publication may produce no event. There is no additional coalescing after acceptance.

The dispatcher runs one flush at a time per group across reloads. A backend should retry a transport request using the same event ID and snapshot within `publish`. Timeout, cancellation, an unknown acknowledgement or a crash between acceptance and recording can leave the outcome uncertain. A subsequent flush creates a new ID and may duplicate an accepted event. A consumer can use `id` to deduplicate redeliveries of the same record. It cannot infer exactly-once delivery from this ID.

## Event version 1

The public `Notification` and `NotificationAlert` structs serialize to JSON. All times use UTC RFC 3339 with milliseconds.

| Fields | Meaning |
|---|---|
| `version`, `id`, `createdAt` | Numeric schema version, UUID and flush snapshot time |
| `team`, `node` | Owning team (null for the general fallback) and named node |
| `receivers` | The node’s own string map, for example `{"slack":"#payments-on-call","pagerduty":"payments"}`. An omitted map becomes `{}`. |
| `groupKey`, `groupLabels` | Stable group identity and grouping labels |
| `status`, `commonLabels`, `commonAnnotations`, `externalURL` | Status is `firing` if any included alert is firing. Common fields cover all selected members. |
| `alerts` | Members ordered by start time and fingerprint, with `fingerprint`, `status`, `labels`, `annotations`, `startsAt`, `endsAt` and `generatorURL` |

Use the recorded status even if a firing member's `endsAt` passes while waiting. The event preserves its actual or defaulted expiry. Each consumer reads its key from the event and can skip events that omit it. Keep credentials in the consumer.

## Development subscriptions

`InMemoryQueue::subscribe()` returns a Tokio receiver. Subscribe before sending alerts. Every active subscriber gets a shared reference to each subsequent event in FIFO order. A late subscriber gets no replay. Dropping it discards its backlog. The queue reserves space for all live subscriptions before committing. A full subscriber rejects the whole publication. Zero subscribers return `Unavailable`.

The binary attaches a single subscriber that outputs newline-delimited JSON to stdout. Logs go to stderr. `--notification-queue-capacity` defaults to 1024 events per subscription. A blocked pipe can fill the queue. A broken pipe causes the binary to report an output error. Shutdown allows up to five seconds for output to drain. Protect the stream as sensitive alert data.

A separate process can read stdout through a pipe. Multiple readers of the same pipe split bytes and do not get independent subscriptions. Use an in-process subscription per module, a local relay that copies each complete line, or a broker for independent processes. There is no durable queue or replay in this build. A crash after redb records an acknowledgement can lose an unread event and suppress a refresh until the next repeat.

## Future Kafka adapter

Publish with `groupKey` as the record key. Keep a group's partition mapping stable and serialize processing and retries per group. Use a separate consumer group per integration that should receive a copy. Monitor producer buffer saturation and consumer lag. See [Kafka partitions and consumer groups](https://kafka.apache.org/41/getting-started/introduction/) and [producer limits and idempotence](https://kafka.apache.org/41/configuration/producer-configs/). A broker acknowledgement and the local redb write are separate operations.
