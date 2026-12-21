#!/usr/bin/env python3
"""Compare Go webhook and Rust queue events and benchmark alert processing."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from math import ceil
import os
from pathlib import Path
from queue import Empty, Queue
import re
import signal
import socket
import subprocess
import sys
import tempfile
from threading import Thread
from time import monotonic, sleep

UPSTREAM_VERSION = "0.28.1"
ALERTS = "/api/v2/alerts"
TIMEOUT = 10
REPEAT_MS = 800


def timestamp(offset=0):
    return (datetime.now(timezone.utc) + timedelta(seconds=offset)).isoformat(
        timespec="milliseconds"
    )


def alert(instance, start, end, **labels):
    return {
        "labels": {"alertname": "InstanceDown", "instance": instance, **labels},
        "annotations": {"summary": "Instance is down"},
        "startsAt": start,
        "endsAt": end,
        "generatorURL": "http://prometheus.example/graph",
    }


def request(connection, method, path, body=None, expected=200):
    connection.request(
        method, path, body, {"Content-Type": "application/json"} if body else {}
    )
    response = connection.getresponse()
    data = response.read()
    if response.status != expected:
        raise RuntimeError(f"{method} {path}: HTTP {response.status}: {data[:500]!r}")
    return data


class WebhookServer(ThreadingHTTPServer):
    request_queue_size = 128


def webhook_handler(deliveries):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received = monotonic()
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            event = (received, self.path, payload)
            self.send_response(204)
            self.end_headers()
            deliveries.put(event)

        def log_message(self, *_args):
            pass

    return Handler


def config(webhook, upstream, *, group_wait="150ms", repeat="1h", benchmark=False):
    route = {
        "receiver": "default",
        "group_by": ["alertname", "batch"] if benchmark else ["alertname"],
        "group_wait": group_wait,
        "group_interval": "200ms",
        "repeat_interval": repeat,
    }
    receivers = ["default"]
    result = {"route": route}
    if not benchmark:
        receivers.append("database")
        route["routes"] = [{
            "receiver": "database",
            "continue": True,
            **({"matchers": ['team="db"']} if upstream else
               {"selector": 'labels.team == "db"'}),
        }, {
            "receiver": "default",
            **({"matchers": ['team=~".*"']} if upstream else {"selector": "true"}),
        }]
        result["inhibit_rules"] = [
            {
                "source_matchers": ['severity="critical"'],
                "target_matchers": ['severity="warning"'],
                "equal": ["cluster"],
            } if upstream else {
                "name": "same-cluster",
                "selector": (
                    'source.labels.severity == "critical" && '
                    'target.labels.severity == "warning" && '
                    "source.labels.cluster == target.labels.cluster"
                ),
            }
        ]
    if upstream:
        result["receivers"] = [
            {"name": name, "webhook_configs": [{"url": f"{webhook}/{name}", "send_resolved": True}]}
            for name in receivers
        ]
    return result


def write_config(path, webhook, upstream, *, teams=None, dense=False, **settings):
    general = config(webhook, upstream, **settings)
    if not upstream:
        general["teams_dir"] = "teams"
        general["route"]["name"] = "fallback"
        general["route"]["receivers"] = {"audit": general["route"].pop("receiver")}
        branches = general["route"].pop("routes", [{"selector": "true", "receiver": "default"}])
        for branch in branches:
            branch["name"] = branch["receiver"]
            branch["receivers"] = {"audit": branch.pop("receiver")}
        if teams:
            general["route"]["group_interval"] = "1h"
        for i in range(teams or 1):
            folder = path.parent / "teams" / f"t{i}"
            folder.mkdir(parents=True)
            if teams:
                # Keep predicate cost and submitted labels constant across modes.
                branches = [{"name": "main", "selector": f'labels.team == "t{0 if dense else i}"',
                             "receivers": {"audit": "default"}}]
            (folder / "alertmanager.yml").write_text(
                json.dumps({"route": {"name": "root", "routes": branches}}), encoding="utf-8")
    path.write_text(json.dumps(general), encoding="utf-8")


@contextmanager
def recorder(deliveries, upstream):
    if not upstream:
        yield None
        return
    with WebhookServer(("127.0.0.1", 0), webhook_handler(deliveries)) as hook:
        thread = Thread(target=hook.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{hook.server_port}"
        finally:
            hook.shutdown()
            thread.join()


def destination(body):
    return body["receiver"] if "receiver" in body else body["receivers"]["audit"]


def read_queue(stream, deliveries):
    for line in stream:
        received = monotonic()
        body = json.loads(line)
        # Expand the compact queue snapshot for comparison with Go webhooks.
        for member in body["alerts"]:
            member["labels"] = {**body["commonLabels"], **member["labels"]}
            member["annotations"] = {**body["commonAnnotations"], **member["annotations"]}
        receiver = destination(body)
        deliveries.put((received, f"/{receiver}", body))


@contextmanager
def server(binary, upstream, *, memory=None, **settings):
    deliveries = Queue()
    with tempfile.TemporaryDirectory(prefix="alertmanager-check-") as folder, recorder(
            deliveries, upstream) as hook:
        root = Path(folder)
        settings_file = root / "alertmanager.yml"
        write_config(settings_file, hook, upstream, **settings)
        # Upstream's log can display the configured address (port zero).
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        address = f"127.0.0.1:{port}"
        flags = (
            [f"--web.listen-address={address}", f"--storage.path={root / 'data'}",
             "--cluster.listen-address="] if upstream else
            [f"--listen-address={address}", f"--data-dir={root / 'data'}"]
        )
        log = root / "server.log"
        with log.open("wb") as output, subprocess.Popen(
            [str(binary), f"--config.file={settings_file}" if upstream else
             f"--config-file={settings_file}", *flags],
            stdout=output if upstream else subprocess.PIPE, stderr=output,
            env={**os.environ, "NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"},
        ) as child:
            if not upstream:
                reader = Thread(target=read_queue, args=(child.stdout, deliveries))
                reader.start()
            try:
                deadline = monotonic() + TIMEOUT
                while child.poll() is None and monotonic() < deadline:
                    with closing(HTTPConnection("127.0.0.1", port, timeout=1)) as probe:
                        try:
                            request(probe, "GET", "/-/ready")
                            break
                        except (OSError, RuntimeError):
                            sleep(0.02)
                else:
                    raise RuntimeError("server did not become ready")
                if memory is not None:
                    memory["ready_rss_mib"] = resident_mib(child.pid)
                yield port, deliveries, child.pid, settings_file
                if memory is not None:
                    memory["after_delivery_rss_mib"] = resident_mib(child.pid)
            except Exception as error:
                raise RuntimeError(f"{binary}: {error}\n{log.read_text()[-4000:]}") from error
            finally:
                stop_server(child, memory)
                if not upstream:
                    reader.join()


def resident_mib(pid):
    rss_kib = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)],
                                     text=True, timeout=TIMEOUT)
    return round(int(rss_kib.strip()) / 1024, 2)


def stop_server(child, memory):
    if child.returncode is not None:
        return
    if memory is None:
        child.terminate()
        try:
            child.wait(timeout=8)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        return

    # Reap with wait4 before Popen can discard this server's resource usage.
    try:
        os.kill(child.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    deadline = monotonic() + 8
    pid, status, usage = os.wait4(child.pid, os.WNOHANG)
    while not pid and monotonic() < deadline:
        sleep(0.02)
        pid, status, usage = os.wait4(child.pid, os.WNOHANG)
    if not pid:
        try:
            os.kill(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        _, status, usage = os.wait4(child.pid, 0)
    child.returncode = os.waitstatus_to_exitcode(status)
    # macOS reports ru_maxrss in bytes and Linux reports it in KiB.
    units_per_mib = 1024 ** (2 if sys.platform == "darwin" else 1)
    memory["peak_rss_mib"] = round(usage.ru_maxrss / units_per_mib, 2)


def collect(deliveries, count):
    deadline = monotonic() + TIMEOUT
    events = []
    try:
        for _ in range(count):
            events.append(deliveries.get(timeout=max(0, deadline - monotonic())))
    except Empty as error:
        raise RuntimeError(f"received {len(events)} of {count} expected notifications") from error
    return events


def quiet(deliveries, seconds):
    try:
        event = deliveries.get(timeout=seconds)
    except Empty:
        return
    raise RuntimeError(f"unexpected notification: {event[1:]}")


def submit(connection, alerts):
    before = monotonic()
    request(connection, "POST", ALERTS, json.dumps(alerts))
    return before


def expect_phase(deliveries, expected, alert_status, since, min_delay=0):
    events = {}
    for received, path, body in collect(deliveries, len(expected)):
        receiver = destination(body)
        if path != f"/{receiver}" or receiver not in expected or receiver in events:
            raise RuntimeError(f"unexpected notification receiver: {path} / {receiver}")
        alerts = body["alerts"]
        expected_statuses = {name: alert_status[name] for name in expected[receiver]}
        status = "firing" if "firing" in expected_statuses.values() else "resolved"
        actual = {item["labels"]["instance"]: item["status"] for item in alerts}
        if body["status"] != status or actual != expected_statuses or len(alerts) != len(actual):
            raise RuntimeError(f"expected {expected_statuses} for {receiver}: {body}")
        elapsed = received - since
        if elapsed < min_delay or elapsed > 2:
            raise RuntimeError(f"{status} notification arrived outside timing window: {elapsed:.3f}s")
        events[receiver] = (elapsed, body)
    return events


def check_repeat(receiver, firing, repeat, upstream):
    first_read, first = firing
    next_read, second = repeat
    observed = next_read - first_read
    if upstream:
        # Go webhooks have no creation time. Keep the existing 50 ms allowance.
        elapsed = timedelta(seconds=observed)
        minimum = timedelta(milliseconds=REPEAT_MS - 50)
    else:
        # Rust schedules repeats from the dispatch flush. Publication and stdout
        # buffering can delay the first read more than the second.
        elapsed = parse_timestamp(second["createdAt"]) - parse_timestamp(first["createdAt"])
        minimum = timedelta(milliseconds=REPEAT_MS)
    if elapsed < minimum:
        raise RuntimeError(
            f"{receiver} repeated before its configured interval of {REPEAT_MS} ms "
            f"(measured {elapsed.total_seconds() * 1000:.1f} ms, reads {observed * 1000:.1f} ms apart)"
        )


def scenario(binary, upstream, end):
    with server(binary, upstream, repeat=f"{REPEAT_MS}ms") as (port, deliveries, _, _), \
            closing(HTTPConnection("127.0.0.1", port, timeout=TIMEOUT)) as connection:
        matcher = (
            {"matchers": [{"name": "instance", "value": "silenced",
                           "isRegex": False, "isEqual": True}]}
            if upstream else {"team": "t0", "selector": 'labels.instance == "silenced"'}
        )
        silence = {**matcher, "startsAt": timestamp(-5), "endsAt": end,
                   "createdBy": "compatibility test", "comment": "mute one alert"}
        request(connection, "POST", "/api/v2/silences", json.dumps(silence))
        start = timestamp()
        alerts = [
            alert("db", start, end, team="db"),
            alert("source", start, end, severity="critical", cluster="a"),
            alert("inhibited", start, end, severity="warning", cluster="a"),
            alert("other-cluster", start, end, severity="warning", cluster="b"),
            alert("silenced", start, end),
        ]
        expected = {"database": ["db"], "default": ["db", "other-cluster", "source"]}
        firing_status = dict.fromkeys(expected["default"], "firing")
        submitted = submit(connection, alerts)
        firing = expect_phase(deliveries, expected, firing_status, submitted, min_delay=0.10)

        # The receivers run independently, so check the repeat interval per receiver.
        repeat = expect_phase(deliveries, expected, firing_status, submitted)
        for receiver in expected:
            check_repeat(receiver, firing[receiver], repeat[receiver], upstream)

        # Both servers need a start earlier than the explicit resolution.
        resolved = timestamp()
        submitted_resolution = submit(connection, [
            {**item, "endsAt": resolved} for item in alerts if
            item["labels"]["instance"] in expected["default"]
        ])
        release_status = {**dict.fromkeys(expected["default"], "resolved"),
                          "inhibited": "firing"}
        release = expect_phase(
            deliveries, {**expected, "default": [*expected["default"], "inhibited"]},
            release_status, submitted_resolution,
        )
        final_end = timestamp()
        previously_inhibited = next(item for item in alerts
                                    if item["labels"]["instance"] == "inhibited")
        final_submission = submit(connection, [{**previously_inhibited, "endsAt": final_end}])
        resolution = expect_phase(
            deliveries, {"default": ["inhibited"]}, {"inhibited": "resolved"}, final_submission
        )
        quiet(deliveries, 0.45)
        phases = {"firing": firing, "repeat": repeat, "release": release, "resolved": resolution}
        for phase, events in phases.items():
            for receiver, (_, body) in events.items():
                if not upstream and body["receivers"] != {"audit": receiver}:
                    raise RuntimeError(f"unexpected receiver map: {body['receivers']}")
                if body["groupKey"] != firing[receiver][1]["groupKey"]:
                    raise RuntimeError(f"{phase} changed the group key for {receiver}")
                for item in body["alerts"]:
                    if parse_timestamp(item["startsAt"]) != parse_timestamp(start):
                        raise RuntimeError(f"{phase} notification changed startsAt: {item}")
                    expected_end = final_end if phase == "resolved" else resolved
                    if (item["status"] == "resolved" and
                            parse_timestamp(item["endsAt"]) != parse_timestamp(expected_end)):
                        raise RuntimeError(f"resolved notification changed endsAt: {item}")
        return phases


def parse_timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def notification_contract(body):
    """Compare fields shared by Go webhooks and Rust queue snapshots."""
    fields = ("status", "groupLabels", "commonLabels", "commonAnnotations")
    result = {field: body[field] for field in fields}
    result["receiver"] = destination(body)
    result["alerts"] = []
    for item in sorted(body["alerts"], key=lambda item: item["labels"]["instance"]):
        fields = ("status", "labels", "annotations", "generatorURL", "fingerprint")
        normalized = {field: item[field] for field in fields}
        result["alerts"].append(normalized)
    return result


def compare(rust, upstream):
    end = timestamp(120)
    reference = scenario(upstream, True, end)
    candidate = scenario(rust, False, end)
    mismatches = []
    for phase, events in reference.items():
        for receiver, (upstream_delay, upstream_body) in events.items():
            rust_delay, rust_body = candidate[phase][receiver]
            print(f"{phase:8} {receiver:8} upstream {upstream_delay * 1000:7.1f} ms"
                  f"  rust {rust_delay * 1000:7.1f} ms")
            left = notification_contract(upstream_body)
            right = notification_contract(rust_body)
            for field in left:
                if left[field] != right[field]:
                    mismatches.append(f"{phase} / {receiver} / {field}:"
                                      f"\n  upstream {left[field]}\n  rust     {right[field]}")
    for mismatch in mismatches:
        print(mismatch)
    return not mismatches


def load(port, deliveries, batches, batch_size, workers, prefix):
    end = timestamp(3600)
    payloads = [
        json.dumps([{
            "labels": {"alertname": "InstanceDown", "instance": f"node-{item}",
                       "batch": f"{prefix}-{batch}"},
            "endsAt": end,
        } for item in range(batch_size)])
        for batch in range(batches)
    ]

    def send_batches(indices):
        timings = {}
        with closing(HTTPConnection("127.0.0.1", port, timeout=TIMEOUT)) as connection:
            for index in indices:
                before = monotonic()
                request(connection, "POST", ALERTS, payloads[index])
                timings[f"{prefix}-{index}"] = (before, monotonic())
        return timings

    sent = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for timings in pool.map(send_batches, (range(i, batches, workers) for i in range(workers))):
            sent.update(timings)

    first_sent = min(before for before, _ in sent.values())
    last_ack = max(ack for _, ack in sent.values())
    ingest, latency = [], []
    last_received = 0
    expected_instances = {f"node-{item}" for item in range(batch_size)}
    for received, path, body in collect(deliveries, batches):
        batch = body["groupLabels"].get("batch")
        if path != "/default" or body["status"] != "firing" or batch not in sent:
            raise RuntimeError(f"unexpected benchmark webhook: {path}, batch {batch}")
        items = body["alerts"]
        if (len(items) != batch_size
                or {item["labels"]["instance"] for item in items} != expected_instances
                or any(item["labels"]["batch"] != batch for item in items)):
            raise RuntimeError(f"incorrect membership for {batch}: "
                               f"received {len(items)} of {batch_size} expected alerts")
        before, acknowledged = sent.pop(batch)
        ingest.append(acknowledged - before)
        latency.append(received - before)
        last_received = max(last_received, received)

    return ingest, latency, first_sent, last_ack, last_received


def percentiles(samples):
    ordered = sorted(samples)
    return {f"p{p}_ms": round(ordered[ceil(p * len(ordered) / 100) - 1] * 1000, 2)
            for p in (50, 95, 99)}


def benchmark(binary, upstream, args):
    memory = {} if sys.platform in ("darwin", "linux") else None
    with server(binary, upstream, memory=memory, group_wait="100ms",
                benchmark=True) as (port, deliveries, _, _):
        load(port, deliveries, args.workers, args.batch_size, args.workers, "warmup")
        ingest, latency, first_sent, last_ack, last_received = load(
            port, deliveries, args.batches, args.batch_size, args.workers, "sample"
        )
    alerts = args.batches * args.batch_size
    return {
        "alerts": alerts, "batches": args.batches, "batch_size": args.batch_size,
        "workers": args.workers,
        "ingest_alerts_per_second": round(alerts / (last_ack - first_sent), 1),
        "observed_alerts_per_second": round(alerts / (last_received - first_sent), 1),
        "post_latency": percentiles(ingest),
        "webhook_latency" if upstream else "queue_output_latency": percentiles(latency),
        "server_memory": memory,
    }


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["compare", "bench"])
    parser.add_argument("--rust", type=Path, default=Path("target/release/alertmanager"))
    parser.add_argument("--upstream", type=Path, help=f"path to upstream v{UPSTREAM_VERSION}")
    parser.add_argument("--batches", type=positive, default=200)
    parser.add_argument("--batch-size", type=positive, default=25)
    parser.add_argument("--workers", type=positive, default=4)
    args = parser.parse_args()
    if args.mode == "compare" and args.upstream is None:
        parser.error("compare requires --upstream")
    try:
        rust = args.rust.resolve(strict=True)
        upstream = args.upstream.resolve(strict=True) if args.upstream else None
        if upstream:
            output = subprocess.check_output([str(upstream), "--version"], text=True,
                                             stderr=subprocess.STDOUT, timeout=TIMEOUT)
            if not re.search(rf"\bversion {re.escape(UPSTREAM_VERSION)}(?:\s|$)", output):
                parser.error(f"--upstream must be Alertmanager v{UPSTREAM_VERSION}: {output}")
        if args.mode == "compare":
            return 0 if compare(rust, upstream) else 1
        result = {"rust": benchmark(rust, False, args)}
        if upstream:
            result[f"upstream_v{UPSTREAM_VERSION}"] = benchmark(upstream, True, args)
        print(json.dumps(result, indent=2))
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
