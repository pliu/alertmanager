# Local Prometheus, Rust Alertmanager and Kafka

From the repository root, with Docker running, install kind, Helm, kubectl, GNU Make, Bash, Git, OpenSSL, curl and jq. The initial setup needs GitHub SSH access to [pliu/k8s-base](https://github.com/pliu/k8s-base). The Rust toolchain runs inside the Docker build.

```sh
make kind_create
make kind_test
```

Open [Alertmanager](http://127.0.0.1:8081/alertmanager/) and [Prometheus](http://127.0.0.1:8081/prometheus/). To select a different loopback port, set `HTTP_PORT` when creating the cluster and reuse that setting when rerunning `kind_create`. The port mapping lives for the lifetime of the cluster.

[Cluster setup](cluster.sh) checks out a pinned base in `.kind/k8s-base` and reuses its two-node layout, image mirrors, local registry and Envoy gateway. It skips the base's Go Alertmanager, logging and example images. The cluster is named `alertmanager`. Its kubeconfig lives in `.kind/kubeconfig`, separate from the default kubectl context and the `agenty` cluster.

[Installation](install.sh) installs the base [Dex chart](dex.sh), registers a dedicated Alertmanager client, builds the Rust image, uses the [Rust projector](../../examples/kind_config.rs) to validate the source and the exact flat ConfigMap files and publishes an image tagged by its content ID to the base registry on localhost:5001. The [local Helm chart](chart/) installs one Rust Alertmanager and one Apache Kafka broker in `monitoring`. [Prometheus overrides](prometheus.yaml) extend the base monitoring values, keep kube-state-metrics and the base rules, disable the Alertmanager subchart, and set the sole API v2 target to `rust-alertmanager.monitoring.svc:9093/alertmanager/api/v2/alerts`.

## Optional sign-in

Open [Alertmanager](http://127.0.0.1:8081/alertmanager/) using the exact loopback host shown by the installer. All views are public. To manage silences, click **Sign in**, enter the username in Dex’s email field and grant access if prompted. These are public local test accounts from the pinned base. Both can read all teams. Neither has administrator access.

| Username | Password | Dex groups | Can manage silences for |
|---|---|---|---|
| `test1` | `password1` | `developers`, `team-a` | Payments |
| `test2` | `password2` | `developers`, `team-b` | Platform and the general fallback |

The projector supplies these example owner groups only where the corresponding YAML files omit `owner_groups`. Override `owner_groups` at the top level of a team file and run `make kind_install` to change the [policy](../../docs/team-routing.md#team-permissions). Set `admin_groups` in the general file to grant global admin rights. Use Sign out to switch accounts.

Envoy forwards the original `/alertmanager/` path to an OAuth2 Proxy sidecar on port 9093. The proxy handles login, the authorization code flow and the session cookie. Rust listens on pod loopback at port 9094 and checks permissions. The client secret and cookie key live in Kubernetes Secrets. Login sessions last up to one hour. Sign in again to pick up a change to Dex group membership.

This setup is for local development with loopback HTTP, public test credentials and open alert ingestion. Prometheus, the internal metrics endpoint and Kafka have separate access paths outside the team policy.

## ConfigMap loader

Edit `examples/alertmanager.yml` and `examples/teams/<team>/alertmanager.yml`, then run `make kind_install`. The build-only `kind_config` helper validates the files and writes a Kubernetes List to `.kind/projected/configmaps.json`. The installer applies it with server-side apply before upgrading Helm. Each file has its own 1 MiB budget. Helm rollback and uninstall leave these example ConfigMaps alone. Helm manages the separate `rust-alertmanager-canary` and `rust-alertmanager-canary-peer` ConfigMaps with the verifier.

The [config-sync sidecar](../../src/bin/config-sync.rs) watches ConfigMaps in the pod namespace labeled `alertmanager-config=rust-alertmanager`. Each must have exactly one text key.

- `rust-alertmanager-general` supplies `alertmanager.yml` with `teams_dir: .`.
- Each other ConfigMap supplies `team-<id>.yml`. The key determines the team ID. Duplicate keys, missing general configuration or an empty team list prevent publication. Check `kubectl --kubeconfig .kind/kubeconfig -n monitoring logs rust-alertmanager-0 -c config-sync` for loader errors.

The loader waits for a complete initial list and validates the files before allowing the server to start. It writes each snapshot to a fresh directory in a shared `emptyDir` and atomically replaces the `current` symlink. Alertmanager reads `/etc/alertmanager/current/alertmanager.yml` on a read-only mount and handles YAML reload errors as usual. Changes across multiple Kubernetes objects can arrive separately. The pod uses a native sidecar and requires a Kubernetes version with that feature enabled.

To try an independent team without rebuilding, apply this example and look for `demo` in the team list.

```sh
kubectl --kubeconfig .kind/kubeconfig -n monitoring apply --server-side -f - <<'YAML'
apiVersion: v1
kind: ConfigMap
metadata:
  name: demo-routes
  labels:
    alertmanager-config: rust-alertmanager
data:
  team-demo.yml: |
    owner_groups: [team-a]
    route:
      name: demo
      routes:
        - name: demo-alert
          selector: 'labels.alertname == "DemoAlert"'
          receivers: {slack: "#demo"}
YAML
curl -fsS http://127.0.0.1:8081/alertmanager/api/v2/teams
```

Remove it with `kubectl --kubeconfig .kind/kubeconfig -n monitoring delete configmap demo-routes`. The installer prunes only its labeled examples with `app.kubernetes.io/managed-by=alertmanager-kind`. Leave that label off independent teams.

Only the loader mounts the Kubernetes token. Its Role permits listing and watching all ConfigMaps in the namespace. The label filters discovery and grants no authorization. Restrict ConfigMap writes to trusted maintainers because these files control routing and silence permissions.

## Continuous delivery check

Open [Canary](http://127.0.0.1:8081/alertmanager/#/canary) and expand any scenario to compare expected and received notifications. The [canary Deployment](chart/templates/canary.yaml) submits real synthetic alerts directly to Alertmanager and verifies Kafka records independently of Prometheus. Verification ends at Kafka. It does not test downstream paging.

| Scenario | Interval | Expected behavior |
|---|---|---|
| Basic delivery | 2 min | One firing alert resolves after 60 seconds. |
| Grouping | 2 min | A and B fire together in one notification and resolve together after 60 seconds. |
| Deduplication | 2 min | Identical submissions at 15 and 30 seconds produce no additional firing notifications before resolution at 60 seconds. |
| Multi-team routing | 5 min | Both `canary` and `canary-peer` publish firing and resolution for the same alert, with separate Kafka keys. |
| Partial resolution | 5 min | A and B fire together. Resolving only A at 60 seconds produces a mixed notification with B still firing. At 120 seconds only B resolves. |

During a Kafka consumer error, the canary reports failed health for every scenario and sets the corresponding health gauges to zero. The HTTP field `lastOutcome` preserves the result of the most recent finished cycle, or is null if none has finished.

Each scenario waits up to 90 seconds on startup for its route and Kafka partitions. Alerts expire 50 seconds after their scheduled resolution if the sender stops. The verifier checks the cycle ID, expected route, Kafka key, receiver, exact member labels and states, timestamps and event order within each group. Each expected notification has a 45-second deadline. The deduplication check also requires delivery before its final refresh. A second publication fails the check. Replays of the same notification ID are counted separately.

Total latency includes the route preview, ingestion and grouping. With `group_wait: 5s` and `group_interval: 15s`, the first flush is due around 5 seconds and the first flush after resolution around 65 seconds. **After flush** measures time from Alertmanager creating the notification to the verifier receiving it. The clocks on both hosts must agree for this breakdown to be useful.

The [JSON results](http://127.0.0.1:8081/alertmanager/api/v2/canary) come directly from the verifier through the gateway. The `scenarios` array contains up to 30 cycles per scenario. The top-level `cycles` field retains the basic delivery history. Success rates exclude pending checks. History resets on verifier restart. Its internal `/metrics` endpoint on port 9095 exposes [overall and per-scenario results](../../docs/observability.md#continuous-delivery-check-in-kind). The standalone Alertmanager binary has no verifier.

Choose **Show synthetic** on [Alerts](http://127.0.0.1:8081/alertmanager/#/alerts) to include alerts labeled `synthetic="true"`. This only affects the UI. Before each POST the sender checks that every alert in the preview has exactly its expected canary routes and receiver `canary: verifier`. Because routing can change between preview and ingestion, exclude synthetic traffic from any consumers that contact real recipients.

## Load testing

Use the [load-test binary](../../README.md#load-test-alert-grouping-and-routing) to preview or send batches that exercise Payments, Platform and the general fallback. The printed UI link filters to that run. The synthetic alerts use separate names from the canary probes. Live runs can publish events to the development Kafka topic.

## Agent queries

The chart deploys one [MCP server](../../docs/modules/mcp.md) from the same image as Alertmanager. The gateway sends `/alertmanager/mcp` directly to the MCP Service. The pod polls the internal Alertmanager and canary Services on a fixed schedule. The endpoint is read-only and unauthenticated. The normal API remains independently accessible.

## Working with the cluster

The Rust image requires `state.redb` format 6. A volume from an earlier format prevents startup. Drain pending events with the old image and preserve the volume before switching to fresh storage. See the [storage notes](../../README.md) for the impact on silences and history.

- Run `make kind_install` after changing Rust, the embedded UI, [general configuration](../../examples/alertmanager.yml) or [team files](../../examples/teams/). Image or pod template changes roll the single pod. Configuration-only changes, including adding and removing teams, update the ConfigMaps in place.
- Allow a few seconds for the loader to publish updates. Alertmanager checks the mounted files every second and confirms changes after 200 ms. Check [Status](http://127.0.0.1:8081/alertmanager/#/status) for applied, retained, skipped and removed teams or a rejected configuration. Keep secrets out of these public files.
- Run `make kind_test` with the example routing. It checks that a temporary team can be added, updated and removed without restarting the pod. It then creates a temporary ConfigMap, waits for Prometheus to fire `AlertmanagerKindTest` through kube-state-metrics, checks that reads and ingestion are public, verifies that anonymous silence changes require login and the removed reload endpoint returns 404 and reads the new Kafka record. It checks that the key matches `groupKey` and the payload selects `payments/checkout`. Cleanup removes the ConfigMap. Normal resolution and group timers still apply. These are real events on the development topic.
- Check [the active Prometheus target](http://127.0.0.1:8081/prometheus/api/v1/alertmanagers) and [the pending outbox count](http://127.0.0.1:8081/prometheus/api/v1/query?query=alertmanager_outbox_pending). A growing `alertmanager_outbox_pending` means delivery to the queue is falling behind.

```sh
kubectl --kubeconfig .kind/kubeconfig -n monitoring get pods,svc,pvc
kubectl --kubeconfig .kind/kubeconfig -n monitoring exec kafka-0 -- \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic alertmanager.notifications --from-beginning --property print.key=true
```

In-cluster consumers connect to `kafka.monitoring.svc:9092`. Use a separate consumer group for each delivery integration. The topic has three partitions and one replica. The [event contract](../../docs/modules/notify.md#kafka) describes ordering and retries. No broker port is published on the host. This setup uses plaintext Kafka on a trusted development network and has no high availability.

## Kafka image cache

The base starts or reuses the shared `agenty-cache-docker-io` pull-through registry on the Docker `kind` network. The chart pins the multi-platform Kafka manifest by digest and uses `IfNotPresent`. A pod restart can reuse the node's image. When a cluster is recreated, containerd can fetch its layers from the registry's persistent Docker volume. The cache has a 30-day lifetime and Docker Hub remains the fallback. The registry name is shared across clusters. No separate Kafka mirror or host-side `docker pull` is needed.

```sh
docker exec alertmanager-worker cat /etc/containerd/certs.d/docker.io/hosts.toml
docker logs agenty-cache-docker-io 2>&1 | grep '/v2/apache/kafka/' | tail
```

## Removal

The following command deletes this cluster and its node-local claims, including Kafka data, Prometheus data and `state.redb`. It leaves the shared image registry and pull-through caches intact.

```sh
kind delete cluster --name alertmanager --kubeconfig .kind/kubeconfig
```
