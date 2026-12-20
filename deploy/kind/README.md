# Local Prometheus, Rust Alertmanager and Kafka

From the repository root, with Docker running, install kind, Helm, kubectl, GNU Make, Bash, Git, curl and jq. The initial setup needs GitHub SSH access to [pliu/k8s-base](https://github.com/pliu/k8s-base). The Rust toolchain runs inside the Docker build.

```sh
make kind_create
make kind_test
```

Open [Alertmanager](http://127.0.0.1:8081/alertmanager/) and [Prometheus](http://127.0.0.1:8081/prometheus/). To select a different loopback port, set `HTTP_PORT` when creating the cluster and reuse that setting when rerunning `kind_create`. The port mapping lives for the lifetime of the cluster.

[Cluster setup](cluster.sh) checks out a pinned base in `.kind/k8s-base` and reuses its two-node layout, image mirrors, local registry and Envoy gateway. It skips the base's Go Alertmanager, Dex, logging and example images. The cluster is named `alertmanager`. Its kubeconfig lives in `.kind/kubeconfig`, separate from the default kubectl context and the `agenty` cluster.

[Installation](install.sh) builds the Rust image, validates the example configuration with the bundled amtool and publishes an image tagged by its content ID to the base registry on localhost:5001. The [local Helm chart](chart/) installs one Rust Alertmanager and one Apache Kafka broker in `monitoring`. [Prometheus overrides](prometheus.yaml) extend the base monitoring values, keep kube-state-metrics and the base rules, disable the Alertmanager subchart, and set the sole API v2 target to `rust-alertmanager.monitoring.svc:9093`.

## Working with the cluster

The Rust image requires `state.redb` format 5. A volume from an earlier format prevents startup. Drain pending events with the old image and preserve the volume before switching to fresh storage. See the [storage notes](../../README.md) for the impact on silences and history.

- Run `make kind_install` after changing Rust, the embedded UI, [general configuration](../../examples/alertmanager.yml) or [team files](../../examples/teams/). The example directory is projected from a ConfigMap. Changes roll the single Rust pod, so keep secrets out of these files. Pending events and notification history survive the rollout. In-memory alerts depend on Prometheus resending them.
- Run `make kind_test` with the example routing. It creates a temporary ConfigMap, waits for Prometheus to fire `AlertmanagerKindTest` through kube-state-metrics, verifies the Rust API and reads the new Kafka record. It checks that the key matches `groupKey` and the payload selects `payments/checkout`. Cleanup removes the ConfigMap. Normal resolution and group timers still apply. These are real events on the development topic.
- Check [the active Prometheus target](http://127.0.0.1:8081/prometheus/api/v1/alertmanagers) and [notification metrics](http://127.0.0.1:8081/alertmanager/metrics). A growing `alertmanager_outbox_pending` means delivery to the queue is falling behind.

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
