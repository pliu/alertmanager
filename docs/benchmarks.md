# Reload routing with 100 teams

Local release builds at `1941dcc`, with parallel routing at `cb8e183`, and with the metrics update each ran five reloads with unchanged files, 5,000 live alerts, 100 teams, one matching team, one group and a one-hour group wait. A concurrent client repeatedly refreshed an alert with cached routing. Times are medians in milliseconds.

| Measurement | Before | Parallel planner | Parallel planner with updated metrics |
|---|---:|---:|---:|
| Reload request | 91.02 | 20.63 | 22.25 |
| Slowest concurrent alert POST per reload | 84.36 | 14.01 | 15.37 |
| Cached POST outside reload | 0.10 | 0.11 | 0.10 |

These short runs were sequential and cannot isolate small changes in instrumentation cost. The generation lock still delays ingestion during preflight. This workload isolates routing cost. It does not measure draining active flushes or rebuilding large numbers of groups.

# Alert lifecycle and reload fixes

Compared release builds of `954139f` and `1e41b16` on the same local SSD. Each workload ran six times per binary with alternating order and fresh disk-backed redb stores.

| Alerts | Groups | Baseline (ms) | Updated (ms) | Change | Updated POST p95 (ms) |
|---:|---:|---:|---:|---:|---:|
| 25 | 1 | 9.17 | 8.96 | -2.3% | 1.36 |
| 5,000 | 20 | 171.36 | 169.13 | -1.3% | 3.31 |
| 5,000 | 200 | 338.67 | 339.05 | +0.1% | 0.77 |
| 12,500 | 500 | 687.12 | 694.27 | +1.0% | 0.53 |

The [paired outbox benchmark](../scripts/outbox_bench.py) checks group membership and waits for the outbox to drain. Times are medians from the first POST through the last stdout event. The single-group run uses the median of 40 isolated submissions with zero wait. Bursts use four clients and a 100 ms group wait. The last column gives the median of the per-run POST p95 values. Ranges overlap at every size. For 500 groups the baseline ranged from 645 to 742 ms and the updated build from 654 to 740 ms.

The [team benchmark](../scripts/team_bench.py) also ran six pairs with 100 matching teams, 25 alerts and ten refreshes before a reload that changed a global setting. The current script changes `resolve_timeout` and polls status. Its elapsed time includes file detection and stabilization, so it cannot be compared directly with these historical HTTP reload timings. The alerts have explicit end times. Each run verified 100 distinct groups and 100 acknowledged publications. Median reload time went from 13.84 to 13.40 ms and median peak process memory from 25.82 to 25.51 MiB. Both builds completed reloads in 10–15 ms. These small samples do not establish a speedup.

The measurements cover local firing events and reloads. They exclude broker latency and downstream delivery. They also do not isolate the cost of waiting for pending store writes before skipping unchanged notifications. The [outbox read contention measurements](#outbox-read-contention) below explain why reads still share the writer lock during database recovery.

# Notification correctness and routing changes

The baseline was `d9d3dc1`, which already batches durable writes. The second binary includes the fixes for resolution history, reloads, inhibition snapshots, recovery and group scheduling. Both used release builds on the same local SSD. Each workload ran six times per binary, alternating which ran first. Every process used a fresh data directory with a disk-backed `state.redb`.

| Alerts | Groups | Baseline (ms) | Updated (ms) | Change | Updated POST p95 (ms) |
|---:|---:|---:|---:|---:|---:|
| 25 | 1 | 9.63 | 9.59 | -0.4% | 1.25 |
| 5,000 | 20 | 172.38 | 175.25 | +1.7% | 3.77 |
| 5,000 | 200 | 370.12 | 372.70 | +0.7% | 0.95 |
| 12,500 | 500 | 784.10 | 758.11 | -3.3% | 0.53 |

The single-group workload reports median latency from POST to queue output over 40 successive groups with zero group wait. Each group drained before the next POST. Burst times span the first POST through the last queue event with four clients and a 100 ms group wait. The POST column reports the median of the six per-run 95th percentiles. Each run warmed up the server, verified every group's membership and waited for the outbox to drain.

The timing ranges overlap at every size. An initial run exposed about 1 ms of extra latency with zero group wait. The scheduler now handles elapsed deadlines immediately, avoiding a rounding delay from registering an expired timer. The table includes that fix. These workloads measure firing notifications through the local stdout queue. They exclude broker latency, downstream delivery, resolution storms and storage failures.

Build the baseline binary in a separate checkout and pass both paths to the [paired benchmark](../scripts/outbox_bench.py). Run from the updated checkout. Set `TMPDIR` to test another volume.

```sh
cargo build --release --locked --bin alertmanager
python3 -B scripts/outbox_bench.py /path/to/baseline/alertmanager target/release/alertmanager
```

<details>
<summary>Individual timings in milliseconds</summary>

| Groups | Version | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 | Run 6 |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Before | 9.85 | 9.89 | 9.63 | 9.63 | 9.57 | 9.60 |
| 1 | After | 9.43 | 9.55 | 9.53 | 9.63 | 9.74 | 9.64 |
| 20 | Before | 169.57 | 175.76 | 171.51 | 180.17 | 173.24 | 166.81 |
| 20 | After | 179.06 | 174.93 | 182.34 | 175.57 | 174.50 | 166.82 |
| 200 | Before | 357.97 | 360.97 | 362.66 | 378.98 | 377.59 | 383.46 |
| 200 | After | 362.81 | 361.97 | 382.47 | 372.21 | 383.10 | 373.18 |
| 500 | Before | 755.89 | 784.59 | 846.32 | 783.62 | 796.42 | 705.69 |
| 500 | After | 761.95 | 705.72 | 818.30 | 754.27 | 764.71 | 745.03 |

</details>

## Outbox read contention

A separate instrumented release build timed each call to `Outbox::heads` in the same bursts. The columns are medians of six runs. Each run summed time waiting for the writer lock and time selecting, reading and decoding ready events. Measurements included empty reads from the start of the burst through drain, with a 30 ms settling period. The paired benchmark above runs without instrumentation.

| Groups | Calls | Waiting for writer (ms) | Selecting and reading (ms) | First POST to last output (ms) |
|---:|---:|---:|---:|---:|
| 20 | 6 | 51.59 | 7.81 | 173.58 |
| 200 | 28 | 137.45 | 9.71 | 365.63 |
| 500 | 66 | 309.91 | 25.02 | 759.27 |

The publisher spends substantial time waiting for the writer. That time overlaps commits that make events available, so it cannot be counted as potential savings. The current implementation keeps the pending index, redb snapshot and database recovery under one lock. A concurrent read experiment would need to pin a consistent index and database generation across reopen and verify `(epoch, sequence)` pairs before publishing. Compare total output and drain times under the same load before adopting that change.

# Durable notification batching

Both release builds used redb on the same local SSD on an Apple M4 Pro running macOS. The baseline was `b31f337`. Each pair ran sequentially with alternating order and a fresh data directory for each process. The table gives the median of six runs.

| Workload | Before (ms) | Batched (ms) | Speedup |
|---|---:|---:|---:|
| 25 alerts, one group at a time | 9.56 | 9.66 | 0.99× |
| 5,000 alerts, 20 groups | 455.63 | 176.85 | 2.58× |
| 5,000 alerts, 200 groups | 3,492.62 | 371.17 | 9.41× |
| 12,500 alerts, 500 groups | 8,597.90 | 750.95 | 11.45× |

The isolated test used zero group wait and reported the median POST-to-output latency for 40 successive groups per run. It waited for the pending outbox count to reach zero between groups. Burst times span the first POST through the last queue event on stdout, including a 100 ms group wait. Four clients each sent a warm-up group before the measured burst. Every batch created a distinct group. The harness checked group membership and verified that the outbox drained after each run.

Use the [benchmark harness](../scripts/alertmanager_check.py) to run the burst workloads on a deployment's storage. Set `TMPDIR` to a directory on that volume. Divide the total alert count by `observed_alerts_per_second` for the burst duration in seconds.

```sh
cargo build --release --locked --bins
python3 scripts/alertmanager_check.py bench --batches 20 --batch-size 250
python3 scripts/alertmanager_check.py bench --batches 200 --batch-size 25
python3 scripts/alertmanager_check.py bench --batches 500 --batch-size 25
```

The measurements include the development queue. Broker latency, storage sync times and the number of groups ready together can change throughput substantially. The HTTP response still confirms acceptance in memory.

<details>
<summary>Individual timings in milliseconds</summary>

| Groups | Version | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 | Run 6 |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Before | 9.45 | 9.80 | 9.53 | 9.86 | 9.45 | 9.60 |
| 1 | Batched | 9.79 | 9.94 | 9.58 | 9.55 | 9.64 | 9.67 |
| 20 | Before | 476.84 | 454.09 | 457.18 | 445.30 | 457.61 | 449.94 |
| 20 | Batched | 187.54 | 180.72 | 171.34 | 166.00 | 180.19 | 173.50 |
| 200 | Before | 3425.22 | 3461.88 | 3547.02 | 3522.66 | 3510.91 | 3474.34 |
| 200 | Batched | 374.48 | 369.36 | 368.33 | 372.97 | 382.64 | 365.41 |
| 500 | Before | 8603.19 | 8670.07 | 8592.61 | 8620.83 | 8591.37 | 8540.60 |
| 500 | Batched | 714.09 | 748.55 | 885.72 | 741.87 | 753.35 | 768.52 |

</details>

# Historical local webhook benchmark

These results predate queue-only publishing. The current scripts measure Rust queue output on stdout and Go webhook arrival over HTTP. The team benchmark records acknowledgement counts and total reload time with memory before and after reload. Use the cited historical revisions for the original delivery and drain measurements.

On an Apple M4 Pro running macOS arm64, the Rust release build ingested more alerts per second and used less peak memory than Go Alertmanager v0.28.1. Go reached the median webhook earlier at both sizes. At 25,000 alerts Rust finished the burst sooner and had lower tail latency.

## Median of six runs per server and size

| Alerts | Server | Ingested/s | Delivered/s | POST p95 (ms) | Webhook p50 (ms) | Webhook p95 (ms) | Webhook p99 (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | Rust | 242,862 | 31,100 | 0.70 | 130.75 | 139.37 | 140.20 | 27.68 |
| 5,000 | Go | 180,602 | 30,896 | 1.08 | 123.08 | 132.30 | 133.47 | 62.31 |
| 25,000 | Rust | 469,530 | 107,575 | 0.33 | 141.74 | 174.57 | 177.36 | 66.88 |
| 25,000 | Go | 315,200 | 92,525 | 0.57 | 123.41 | 210.41 | 229.97 | 130.14 |

## Method

Measured the working tree after the audit fixes with rustc 1.100.0 and the official Darwin arm64 Go release. Each pair ran sequentially, alternating which server ran first. The [benchmark harness](../scripts/alertmanager_check.py) from commit `2c0f994` started a fresh process and data directory for each run. Both servers delivered every expected batch and alert.

Four local clients each sent a warm-up batch followed by their share of the measured burst. Each batch held 25 distinct alerts and created one group. A single receiver accepted webhooks over loopback. Both configurations used a 100 ms group wait. Go clustering was disabled. The Rust group cap was disabled and its concurrency limit was 64 webhook attempts.

Ingestion spans the first POST through the last acknowledgement. Delivery spans the first POST through the last webhook arrival. Webhook latency starts at the batch POST and includes the group wait. The Python receiver timestamps incoming requests before reading their bodies. Peak RSS covers the whole server process, including warm-up, and excludes the clients and receiver. Each percentile in the summary is the median of six per-run percentiles.

The fixed wait and local Python receiver affect the delivery rates. The larger burst spreads the fixed wait across more alerts. These figures describe a short burst of new groups on one route. They do not estimate sustained capacity, repeated updates, large sets of silences, expensive CEL selectors, retries, clustering or remote receivers.

## Reproducing the workload

Build with `cargo build --release --locked --bins` and set `UPSTREAM` to the path of the extracted v0.28.1 binary. Each command runs one pair with Rust first. For the alternating order measurements, the same harness's `benchmark` function was called directly in reverse order on even runs.

```sh
python3 scripts/alertmanager_check.py bench --upstream "$UPSTREAM" --batches 200
python3 scripts/alertmanager_check.py bench --upstream "$UPSTREAM" --batches 1000
```

<details>
<summary>Individual runs</summary>

| Alerts | Server | Run | Ingested/s | Delivered/s | POST p95 (ms) | Webhook p50 (ms) | Webhook p95 (ms) | Webhook p99 (ms) | Peak RSS (MiB) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | Rust | 1 | 321,871.20 | 32,182.10 | 0.47 | 129.44 | 139.44 | 140.25 | 27.69 |
| 5,000 | Rust | 2 | 251,013.50 | 30,974.20 | 0.61 | 133.34 | 141.01 | 141.54 | 27.59 |
| 5,000 | Rust | 3 | 242,656.60 | 31,228.70 | 0.71 | 131.23 | 138.96 | 139.70 | 27.72 |
| 5,000 | Rust | 4 | 214,034.60 | 30,793.70 | 0.91 | 129.41 | 138.55 | 139.33 | 27.72 |
| 5,000 | Rust | 5 | 243,066.50 | 31,225.40 | 0.76 | 132.43 | 139.30 | 140.15 | 27.66 |
| 5,000 | Rust | 6 | 234,576.10 | 30,913.20 | 0.69 | 130.26 | 139.93 | 140.85 | 27.52 |
| 5,000 | Go | 1 | 161,203.90 | 30,944.60 | 1.33 | 121.78 | 131.05 | 131.76 | 62.44 |
| 5,000 | Go | 2 | 184,789.70 | 31,416.50 | 0.92 | 123.79 | 132.97 | 134.49 | 61.97 |
| 5,000 | Go | 3 | 164,303.00 | 30,846.50 | 1.12 | 121.57 | 131.63 | 132.45 | 63.39 |
| 5,000 | Go | 4 | 179,075.30 | 31,544.40 | 1.06 | 122.36 | 131.04 | 132.37 | 62.19 |
| 5,000 | Go | 5 | 182,128.90 | 30,464.60 | 1.09 | 127.02 | 144.23 | 151.26 | 63.17 |
| 5,000 | Go | 6 | 198,337.90 | 30,543.90 | 0.95 | 125.91 | 146.85 | 152.25 | 61.70 |
| 25,000 | Rust | 1 | 469,152.10 | 103,438.90 | 0.33 | 141.80 | 183.66 | 188.15 | 66.53 |
| 25,000 | Rust | 2 | 487,266.90 | 110,545.50 | 0.32 | 141.67 | 172.21 | 174.71 | 66.95 |
| 25,000 | Rust | 3 | 469,907.90 | 109,721.40 | 0.33 | 141.20 | 171.99 | 174.41 | 66.91 |
| 25,000 | Rust | 4 | 463,223.20 | 105,296.20 | 0.33 | 146.62 | 180.99 | 183.29 | 66.84 |
| 25,000 | Rust | 5 | 439,197.80 | 107,127.50 | 0.36 | 140.01 | 173.75 | 176.25 | 66.97 |
| 25,000 | Rust | 6 | 472,906.80 | 108,022.90 | 0.34 | 143.15 | 175.40 | 178.47 | 66.86 |
| 25,000 | Go | 1 | 314,578.00 | 96,766.50 | 0.58 | 123.45 | 207.50 | 223.69 | 127.69 |
| 25,000 | Go | 2 | 318,494.00 | 92,843.30 | 0.57 | 122.52 | 207.85 | 222.50 | 130.12 |
| 25,000 | Go | 3 | 301,730.70 | 92,206.80 | 0.61 | 123.68 | 210.16 | 223.40 | 128.67 |
| 25,000 | Go | 4 | 306,503.40 | 91,951.00 | 0.58 | 123.37 | 210.65 | 236.33 | 130.17 |
| 25,000 | Go | 5 | 315,821.20 | 76,930.80 | 0.56 | 123.95 | 290.11 | 301.50 | 131.88 |
| 25,000 | Go | 6 | 319,814.80 | 92,979.70 | 0.56 | 123.18 | 223.67 | 236.25 | 130.70 |

</details>

## Team fan-out and reload

Run `python3 -B scripts/team_bench.py` after `cargo build --release --locked --bins`.

For each all-matching case, the script also times `GET /api/v2/alerts/groups?team=t0` for 25 alerts. It compares the median of 30 warm reads with one nonmatching silence on t0 (`one_silence_ms`) against 30 reads after adding a matching silence on every other team (`one_per_team_ms`). It reports the first read after the writes separately (`first_read_ms`) and checks that none of the other teams’ silences affect t0. These are local HTTP query timings including serialization.
The earlier Go comparison above predates team routing. These measurements use
the Rust release binary from 8197092 on macOS arm64, one fresh process per row.
Each POST contains the same 25 distinct instances with one alert name.
Cold measures the first POST on a warm connection. Refresh is the median of
ten more POSTs after the recorder receives every initial webhook. Each tree checks one equality. The sparse case
matches only t0 and the dense case matches every team. Both one-team cases
therefore exercise the same workload.

| Teams | Matches | Cold ms | Refresh ms | Groups | Calls | Queued | Mean wait ms | RSS before MiB | RSS in drain MiB | Stage ms |
|---:|:---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | one | 0.274 | 0.406 | 1 | 1 | 0 | 0.000 | 15.17 | 15.45 | 3.02 |
| 1 | all | 0.590 | 0.363 | 1 | 1 | 0 | 0.000 | 14.97 | 15.20 | 3.06 |
| 10 | one | 0.827 | 0.521 | 1 | 1 | 0 | 0.000 | 15.17 | 15.42 | 6.87 |
| 10 | all | 1.076 | 0.669 | 10 | 10 | 0 | 0.000 | 16.44 | 16.75 | 2.59 |
| 100 | one | 0.998 | 0.457 | 1 | 1 | 0 | 0.000 | 15.66 | 16.92 | 14.79 |
| 100 | all | 2.821 | 0.800 | 100 | 100 | 36 | 4.365 | 23.12 | 26.33 | 11.01 |

Each team can create one group and all groups target the same local webhook.
The harness checks actual owners and membership. Mean wait divides the queue
histogram sum by all calls, including immediate acquisitions of the 64 permits.
The first t0 response stays open through refresh and staging so both pipelines
are resident for the RSS sample. This occupies one delivery permit and can
increase queue time and memory. Only waits produce histogram samples. The
36 queued attempts in the last row waited about 12.1 ms each on average.
The Go comparison runs the same branches in one Rust team and checks the
qualified Rust receiver before comparing payloads with Go.
Stage time includes the HTTP request and polling until the candidate appears in
status. It excludes the rest of the drain. RSS samples are snapshots. The
single cold observations, synthetic predicates, loopback receiver and small
group counts make this a scaling check only. Avoid extrapolating to a memory
limit for production.

### Reload after the dispatch refactor

The same six cases ran against the macOS arm64 release build with separate
planning, scheduling and reload handoff modules. The benchmark now also
reports `peak_rss_mib` on macOS and Linux. This is the process high-water
mark from `wait4` across startup, delivery, reload and shutdown. It can
exceed the sample taken while the old dispatcher drains.

| Teams | Matches | Stage ms | RSS before MiB | RSS in drain MiB | Peak RSS MiB |
|---:|:---|---:|---:|---:|---:|
| 1 | one | 3.03 | 15.47 | 15.75 | 15.94 |
| 1 | all | 3.00 | 15.36 | 15.58 | 15.81 |
| 10 | one | 5.53 | 15.34 | 15.72 | 16.03 |
| 10 | all | 7.30 | 16.42 | 16.89 | 17.00 |
| 100 | one | 18.46 | 16.14 | 17.48 | 17.70 |
| 100 | all | 14.80 | 23.64 | 27.05 | 27.80 |

Each row is a single run. Polling and local scheduling contribute to the
measured staging time. These samples are too small to establish a speedup.
