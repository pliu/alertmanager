#!/usr/bin/env python3
"""Measure team fan-out on a local release binary. Uses only the standard library."""

from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
import sys
from pathlib import Path
from statistics import median
from threading import Event
from time import monotonic, sleep

from alertmanager_check import (
    ALERTS, TIMEOUT, collect, quiet, request, resident_mib, server, timestamp,
)


def sample_reload(port, conn, path, pid, gate):
    # Mark the replacement so we only sample RSS when both generations exist.
    config = json.loads(path.read_text(encoding="utf-8"))
    config["global"]["max_reload_buffer_alerts"] = 12345
    path.write_text(json.dumps(config), encoding="utf-8")
    before = resident_mib(pid)
    with ThreadPoolExecutor(max_workers=1) as pool, \
            closing(HTTPConnection("127.0.0.1", port, timeout=TIMEOUT)) as admin:
        start = monotonic()
        reload_request = pool.submit(request, admin, "POST", "/-/reload")
        try:
            while monotonic() - start < 4:
                if reload_request.done():
                    reload_request.result()
                    raise RuntimeError("reload finished before staging sample")
                status = json.loads(request(conn, "GET", "/api/v2/status"))
                if "max_reload_buffer_alerts: 12345" in status["config"]["original"]:
                    staged = monotonic()
                    during = resident_mib(pid)
                    if reload_request.done():
                        raise RuntimeError("reload finished before drain sample")
                    break
                sleep(0.001)
            else:
                raise RuntimeError("replacement never staged")
        finally:
            gate.set()
        if reload_request.result():
            raise RuntimeError("expected clean reload")
    return before, during, round((staged - start) * 1000, 2)


def measure(binary, teams, dense):
    matches = teams if dense else 1
    gate = Event()
    memory = {} if sys.platform in ("darwin", "linux") else None
    with server(binary, False, gate=gate, benchmark=True, teams=teams, dense=dense,
                group_wait="200ms", memory=memory) as (port, deliveries, pid, path), \
            closing(HTTPConnection("127.0.0.1", port, timeout=TIMEOUT)) as conn:
        instances = {f"node-{i}" for i in range(25)}
        end = timestamp(180)
        payload = json.dumps([
            {"labels": {"alertname": "Down", "instance": name, "team": "t0"}, "endsAt": end}
            for name in sorted(instances)
        ])
        def post_ms():
            start = monotonic()
            request(conn, "POST", ALERTS, payload)
            return (monotonic() - start) * 1000

        request(conn, "GET", "/-/ready")
        cold = post_ms()
        events = collect(deliveries, matches)
        quiet(deliveries, 0.05)
        refresh = median(post_ms() for _ in range(10))
        seen = set()
        for _, target, body in events:
            if (target != "/default" or body["receiver"] != "shared/default"
                    or body["status"] != "firing" or len(body["alerts"]) != len(instances)
                    or {a["labels"]["instance"] for a in body["alerts"]} != instances):
                raise RuntimeError("unexpected delivery or membership")
            seen.add(body["groupKey"].split("/")[1])
        if seen != {f"t{i}" for i in range(matches)}:
            raise RuntimeError(f"unexpected group owners: {seen}")
        metrics = request(conn, "GET", "/metrics").decode().splitlines()

        def metric(name, *, optional=False):
            values = [float(line.split()[-1]) for line in metrics
                      if line.split("{")[0].split(" ")[0] == "alertmanager_" + name]
            if not values and not optional:
                raise RuntimeError(f"missing metric: {name}")
            return sum(values)

        groups = metric("dispatcher_aggregation_groups")
        # No queue series exists until a delivery actually waits.
        queue_count = metric("notification_queue_seconds_count", optional=True)
        if groups != matches or queue_count > matches:
            raise RuntimeError(f"unexpected groups {groups} or queue samples {queue_count}")
        wait_ms = metric("notification_queue_seconds_sum", optional=not queue_count) * 1000 / matches
        before, during, stage_ms = sample_reload(port, conn, path, pid, gate)
        quiet(deliveries, 0.25)
    # The server context collects the process high-water mark at exit.
    return dict(teams=teams, match="all" if dense else "one", cold_ms=round(cold, 3),
                refresh_median_ms=round(refresh, 3), groups=int(groups), calls=len(events),
                queued=int(queue_count), queue_mean_ms=round(wait_ms, 4), before_mib=before,
                drain_mib=during, stage_ms=stage_ms,
                peak_rss_mib=memory["peak_rss_mib"] if memory is not None else None)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--rust", type=Path, default=Path("target/release/alertmanager"))
    args = parser.parse_args()
    for team_count in (1, 10, 100):
        for all_match in (False, True):
            print(json.dumps(measure(args.rust, team_count, all_match)), flush=True)
