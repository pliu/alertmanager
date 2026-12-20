# Notification publishing

Alertmanager publishes one event per due group. It copies the matching node’s entire `receivers` map onto that event. An empty map still produces an event. Groups on separate nodes have independent keys and timers even when their maps are identical. The server never contacts delivery destinations.

## Decision

At flush time the notifier evaluates node time intervals, the owning team’s silences and global inhibition. It compares the remaining alerts with the latest locally committed firing set for the `groupKey`.

- Publish when an eligible firing fingerprint is new, a previously committed member resolves, or an unchanged firing set reaches `repeat_interval`. Every publication includes all currently eligible firing members and only the eligible resolutions for members whose firing was committed for this group.
- Skip empty and unchanged sets between repeats. A muted resolution retires the firing fingerprint without publishing it or resetting the last notification time.
- Classification separates firing and resolved members by suppression. History uses the muted firing fingerprints directly. A sibling publication preserves the obligation to resolve previously published members that are muted but still firing. If they become eligible while still firing, publish them again. Before skipping an eligible firing or a resolution, wait for selected writes and recheck any changed history. A cancelled flush can still finish its disk transaction. A history conflict triggers one fresh decision with the same classified members. An I/O error leaves the retry to the group timer.
- Preserve unreplayed members of a partially rebuilt group after restart until their original expiry. A publication for a sibling does not extend their deadline.
- Commit the immutable event and updated firing set together. History survives configuration reloads and lasts at least twice the longer of the group and repeat intervals. Pending events survive history expiry.

A receiver map edit preserves the group’s publication history and schedule. Events already in the outbox keep their original map. The next publication uses the new map. If the next event is a resolution, a newly added destination may receive it without the earlier firing, and a removed destination will receive no automatic resolution.

## Publishing interface

`App::new` takes a validated configuration and an `Arc<dyn NotificationQueue>` and returns the application directly. One publisher drains the outbox independently of configuration generations. The notifier builds each immutable event in `src/notify/snapshot.rs` using the contract in `src/notification_event.rs`. The publisher in `src/publisher.rs` depends on the outbox and the queue. The queue interface lives in `src/queue.rs` and has one asynchronous operation.

```rust
async fn publish(&self, event: Arc<Notification>) -> Result<(), PublishError>;
```

`Ok(())` transfers responsibility for the snapshot to the queue. For a durable backend it must mean the broker has acknowledged the write. Internal producer buffering alone is insufficient.

## Transactional outbox

1. The notifier freezes the event, including its UUID, labels, receiver map and firing or resolved status. The store compares the firing history used by the decision with the current record under the writer lock. A single durable transaction stores the snapshot and advances the history. A muted retirement can update history alone. A check that still observes a known firing can also extend history if the next check would reach its expiry. This preserves the original notification time for repeat scheduling.
2. Successful commit completes the group flush. The group can forget resolved members. Later changes to routing, silences or alert state cannot rewrite the snapshot. A new repeat or resolution gets its own ID, even while an earlier event awaits publication.
3. The publisher reads up to 16 groups concurrently, with one unacknowledged head per group. A failed, rejected or ambiguous attempt retains the event. A 30-second timeout also counts as ambiguous. Retries start after one second and double to a maximum of one minute. Backoff is process-local. Other groups can proceed while a group waits.
4. An acknowledgement removes only that group’s matching head. If deletion fails or panics, the running process retries deletion alone. Unexpected publisher worker failures increment the storage failure counter and restart the worker after one second. Pending events may replay with the same UUID. On restart the publisher resumes every outstanding event without waiting for Prometheus or looking up the original route.

This is at-least-once publication after commit, assuming storage survives and the queue eventually accepts the event. A crash after broker acceptance and before local deletion can replay the same UUID. Consumers should deduplicate by `id`. Use `groupKey` for ordering. Distinct event IDs in the same group can represent intentional repeats.

Alert ingestion and group timers remain in memory. A crash before commit can lose a decision. If a local transaction fails, the group retains its members and evaluates current state on its next flush. A subsequent change can supersede an uncommitted firing. Disk exhaustion can prevent new commits or removal of acknowledged events. There is no age or size eviction policy for pending records. Monitor [outbox metrics and disk capacity](../observability.md).

## Event version 2

The public `Notification` and `NotificationAlert` structs serialize to JSON. All times use UTC RFC 3339 with milliseconds.

| Fields | Meaning |
|---|---|
| `version`, `id`, `createdAt` | Numeric schema version, random UUIDv4 and flush snapshot time |
| `team`, `node` | Owning team (null for the general fallback) and named node |
| `receivers` | The node’s own string map, for example `{"slack":"#payments-on-call","pagerduty":"payments"}`. An omitted map becomes `{}`. |
| `groupKey`, `groupLabels` | Stable group identity and grouping labels |
| `status`, `commonLabels`, `commonAnnotations`, `externalURL` | Status is `firing` if any included alert is firing. Each common map contains only entries with the same key and value on every included member. |
| `alerts` | Members ordered by start time and fingerprint, with `fingerprint`, `status`, member-specific `labels` and `annotations`, `startsAt`, `endsAt` and `generatorURL` |

Version 2 stores shared labels and annotations once per notification. A key missing from even one member stays on the members that have it. A single-alert event has empty member maps. The fingerprint still identifies the complete label set. The common maps can change between notifications for the same group.

To reconstruct a member, merge this event's `commonLabels` with its `labels` and `commonAnnotations` with its `annotations`. Rust consumers can call `event.full_labels(member)` and `event.full_annotations(member)`. For JSON lines, this jq filter expands all members while preserving the rest of the event.

```sh
jq -c '.commonLabels as $labels | .commonAnnotations as $annotations |
  .alerts[] |= (.labels = ($labels + .labels) | .annotations = ($annotations + .annotations))'
```

The snapshot is compact before the outbox transaction, so redb, Kafka and stdout use the same representation. Pending snapshots keep their original version on retry. Alert ingestion and the alerts API still use complete maps.

Use the recorded status even if a firing member's `endsAt` passes while waiting. The event preserves its actual or defaulted expiry. Each consumer reads its key from the event and can skip events that omit it. Keep credentials in the consumer.

## Development queue

`queue::in_memory(capacity)` returns a publisher and one Tokio receiver. The receiver reads events in FIFO order. Publishing returns `Full` when the channel fills and `Unavailable` after the receiver closes. In either case, the outbox retains the event for retry.

The binary writes newline-delimited JSON to stdout. Logs go to stderr. `--notification-queue-capacity` defaults to 1024 events. A blocked pipe can fill the queue. A broken pipe causes the binary to report an output error. Shutdown allows up to five seconds for output to drain. Protect the stream as sensitive alert data.

A separate process can read stdout through a pipe. Use a relay that copies complete lines or a broker if several processes need independent copies. The development queue acknowledges an event as soon as it enters the channel. The outbox can then delete the event before stdout is flushed. A crash in that window loses the unread copy.

## Kafka

Use `--kafka-brokers host:9092[,host:9092]` for a trusted plaintext cluster. The topic defaults to `alertmanager.notifications`. Provision it before starting the server. The [kind deployment](../../deploy/kind/README.md) handles this during setup. No delivery integrations run inside Alertmanager.

The [queue adapter](../../src/queue/kafka.rs) uses [Confluent’s native Rust client](https://docs.confluent.io/kafka-clients/rust/current/overview.html) for Kafka 4.0 or newer. Optional compression, authentication and TLS features are disabled. It initializes one shared producer on first publication. Bootstrap DNS runs on a blocking worker. If initialization fails, the outbox retries it. HTTP readiness says the server accepts alerts and does not imply broker connectivity.

| Producer setting | Value | Effect |
|---|---|---|
| `bootstrap.servers` | `--kafka-brokers` | The kind deployment uses `kafka.monitoring.svc:9092` |
| `client.id` | `alertmanager` | Identifies the producer in broker logs |
| `partitioner.type` | `ConsistentRandomPartitioner` | Preserves CRC32 partitioning of UTF-8 `groupKey` keys |
| `enable.idempotence` | `true` | Deduplicates producer retries within a session |
| `acks` | `all` | Requires acknowledgement from all in-sync replicas. The local topic has one replica |
| `max.block.ms` | `5000` | Combined wait for metadata and producer buffer space when enqueueing |
| `request.timeout.ms` | `10000` | Response timeout per broker request |
| `delivery.timeout.ms` | `20000` | Delivery budget after enqueueing, including broker requests and retries |
| `max.request.size` | `16777216` | Producer request limit in bytes, including overhead |

A successful `send().await` returns a delivery future. Only a successful `get().await` on that future lets the publisher remove the event. The outer 30-second deadline covers the entire attempt, including initialization. A timeout leaves the original JSON snapshot in redb for retry. After the publisher’s shutdown grace period the server closes the producer without a second drain.

The kind broker disables automatic topic creation and raises `message.max.bytes` to 16 MiB. The [Kafka default](https://kafka.apache.org/41/configuration/broker-configs/#message.max.bytes) is about 1 MiB per batch. The producer cannot raise that limit. For another cluster, check the topic’s `max.message.bytes` and broker settings before publishing large groups. An oversized snapshot stays pending and blocks later events for that group. Monitor outbox age and publish failures.

Delivery remains at least once. A crash after broker acknowledgement and before outbox deletion can replay the same ID. Consumers should deduplicate by `id`, preserve per-group ordering and keep the partition count stable. Use one consumer group per integration that needs a copy. See [Kafka partitions and consumer groups](https://kafka.apache.org/41/getting-started/introduction/) and [producer configuration](https://kafka.apache.org/41/configuration/producer-configs/).
