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

## Configuration projection

Keep writing teams under `examples/teams/<team>/alertmanager.yml`. Helm packages the entire configuration in one ConfigMap with `teams_dir: .` and one `team-<team>.yml` key per team. The pod mounts the whole volume. Alertmanager reads through the `..data` symlink so it sees the projected file list when kubelet switches generations. No team names or configuration checksum appear in the pod template.

## Working with the cluster

The Rust image requires `state.redb` format 6. A volume from an earlier format prevents startup. Drain pending events with the old image and preserve the volume before switching to fresh storage. See the [storage notes](../../README.md) for the impact on silences and history.

- Run `make kind_install` after changing Rust, the embedded UI, [general configuration](../../examples/alertmanager.yml) or [team files](../../examples/teams/). Image or pod template changes roll the single pod. Configuration-only changes, including adding and removing teams, update the ConfigMap in place.
- Allow time for kubelet to project the ConfigMap after Helm finishes. Alertmanager checks the mounted files every second and confirms changes after 200 ms. Check [Status](http://127.0.0.1:8081/alertmanager/#/status) for applied, retained, skipped and removed teams or a rejected configuration. Keep secrets out of these public files.
- Run `make kind_test` with the example routing. It creates a temporary ConfigMap, waits for Prometheus to fire `AlertmanagerKindTest` through kube-state-metrics, checks that reads and ingestion are public, verifies that anonymous silence changes require login and the removed reload endpoint returns 404 and reads the new Kafka record. It checks that the key matches `groupKey` and the payload selects `payments/checkout`. Cleanup removes the ConfigMap. Normal resolution and group timers still apply. These are real events on the development topic.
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
