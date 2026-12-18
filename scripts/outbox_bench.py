#!/usr/bin/env python3
"""Compare two Rust release binaries with fresh, disk-backed outboxes."""

from argparse import ArgumentParser
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
from statistics import median
from time import monotonic, sleep

from alertmanager_check import TIMEOUT, load, percentiles, positive, quiet, request, server


def drain(port):
    deadline = monotonic() + TIMEOUT
    with closing(HTTPConnection("127.0.0.1", port, timeout=TIMEOUT)) as conn:
        while monotonic() < deadline:
            metrics = request(conn, "GET", "/metrics").decode()
            for line in metrics.splitlines():
                if line.startswith("alertmanager_outbox_pending "):
                    if float(line.split()[1]) == 0:
                        return monotonic()
                    break
            else:
                raise RuntimeError("missing alertmanager_outbox_pending metric")
            sleep(0.01)
    raise RuntimeError("outbox did not drain")


def measure(binary, groups, size):
    isolated = groups == 1
    workers = 1 if isolated else 4
    wait = "0s" if isolated else "100ms"
    with server(binary.resolve(), False, group_wait=wait, benchmark=True) as (
            port, queue, _, config):
        if not (config.parent / "data" / "state.redb").is_file():
            raise RuntimeError("expected disk-backed redb")
        load(port, queue, workers, size, workers, "warmup")
        drain(port)
        posts, events, elapsed, drained = [], [], [], []
        for i in range(40 if isolated else 1):
            post, event, start, _, end = load(port, queue, groups, size, workers, f"sample{i}")
            elapsed.append((end - start) * 1000)
            drained.append((drain(port) - start) * 1000)
            posts.extend(post)
            events.extend(event)
        quiet(queue, 0.02)
    return {
        "last_output_ms": median(elapsed),
        "drain_ms": median(drained),
        "post_p95_ms": percentiles(posts)["p95_ms"],
        "event_p95_ms": percentiles(events)["p95_ms"],
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--runs", type=positive, default=6, help="pairs per workload")
    args = parser.parse_args()
    binaries = {"before": args.before, "after": args.after}
    for groups, size in [(1, 25), (20, 250), (200, 25), (500, 25)]:
        results = {name: [] for name in binaries}
        for i in range(args.runs):
            for name in (reversed(binaries) if i % 2 else binaries):
                results[name].append(measure(binaries[name], groups, size))
        for name, runs in results.items():
            medians = {key: round(median(row[key] for row in runs), 2) for key in runs[0]}
            print(json.dumps({
                "groups": groups, "alerts_per_group": size, "binary": name,
                "median": medians, "runs": runs,
            }), flush=True)


if __name__ == "__main__":
    main()
