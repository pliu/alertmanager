#!/usr/bin/env python3
"""Measure team fan-out on a local release binary. Uses only the standard library."""

from argparse import ArgumentParser
from contextlib import closing
from http.client import HTTPConnection
import json
import sys
from pathlib import Path
from statistics import median
from time import monotonic, sleep

from alertmanager_check import (
    ALERTS, TIMEOUT, collect, quiet, request, resident_mib, server, timestamp,
)


def sample_reload(conn, path, pid):
    config = json.loads(path.read_text(encoding="utf-8"))
    config.setdefault("global", {})["resolve_timeout"] = "7m"
    before = resident_mib(pid)
    start = monotonic()
    path.write_text(json.dumps(config), encoding="utf-8")
    while monotonic() - start < TIMEOUT:
        status = json.loads(request(conn, "GET", "/api/v2/status"))
        if "resolve_timeout: 7m" in status["config"]["original"]:
            break
        sleep(0.02)
    else:
        raise RuntimeError("replacement was not activated")
    elapsed = monotonic() - start
    return before, resident_mib(pid), round(elapsed * 1000, 2)


def measure_silences(conn, teams, end):
    """Hold the selected team and response size fixed while other teams gain silences."""
    path = ALERTS + "/groups?team=t0"

    def sample():
        start = monotonic()
        body = request(conn, "GET", path)
        elapsed = (monotonic() - start) * 1000
        groups = json.loads(body)
        if (len(groups) != 1 or len(groups[0]["alerts"]) != 25
                or any(a["status"]["silencedBy"] for a in groups[0]["alerts"])):
            raise RuntimeError("unrelated team silenced t0 or changed its membership")
        return elapsed

    def silence(team, selector):
        request(conn, "POST", "/api/v2/silences", json.dumps({
            "team": team, "selector": selector, "endsAt": end,
            "createdBy": "team_bench", "comment": "benchmark",
        }))

    silence("t0", 'labels.instance == "absent"')
    sample()
    baseline = median(sample() for _ in range(30))
    for i in range(1, teams):
        silence(f"t{i}", "has(labels.instance)")
    refreshed = sample()
    loaded = median(sample() for _ in range(30))
    return dict(one_silence_ms=round(baseline, 3), first_read_ms=round(refreshed, 3),
                one_per_team_ms=round(loaded, 3))


def measure(binary, teams, dense):
    matches = teams if dense else 1
    memory = {} if sys.platform in ("darwin", "linux") else None
    with server(binary, False, benchmark=True, teams=teams, dense=dense,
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
            if (target != "/default" or body["receivers"] != {"audit":"default"}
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
        accepted = metric("notifications_acknowledged_total")
        if groups != matches or accepted != matches:
            raise RuntimeError(f"unexpected groups {groups} or publications {accepted}")
        publish_ms = metric("notification_latency_seconds_sum") * 1000 / matches
        before, after, reload_ms = sample_reload(conn, path, pid)
        quiet(deliveries, 0.25)
        silence_ms = measure_silences(conn, teams, end) if dense else {}
    # The server context collects the process high-water mark at exit.
    return dict(teams=teams, match="all" if dense else "one", cold_ms=round(cold, 3),
                refresh_median_ms=round(refresh, 3), groups=int(groups), calls=len(events),
                acknowledged=int(accepted), publish_mean_ms=round(publish_ms, 4), before_mib=before,
                after_reload_mib=after, reload_ms=reload_ms,
                peak_rss_mib=memory["peak_rss_mib"] if memory is not None else None, **silence_ms)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--rust", type=Path, default=Path("target/release/alertmanager"))
    args = parser.parse_args()
    for team_count in (1, 10, 100):
        for all_match in (False, True):
            print(json.dumps(measure(args.rust, team_count, all_match)), flush=True)
