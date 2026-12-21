"""Run the native Rust test binaries concurrently after a single Cargo build."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import subprocess
import sys


def test_binaries():
    build = subprocess.run(
        ["cargo", "test", "--locked", "--all-targets", "--no-run",
         "--message-format=json-render-diagnostics"],
        stdout=subprocess.PIPE,
    )
    if build.returncode:
        sys.exit(build.returncode)
    for message in map(json.loads, build.stdout.splitlines()):
        if message.get("executable") and message["profile"]["test"]:
            yield message["target"]["name"], message["executable"]


def main():
    # Start the suites waiting on real reload timers first. Each binary
    # already runs its own tests in parallel, so limit concurrent processes.
    suites = sorted(test_binaries(), key=lambda s: s[0] not in {"end_to_end", "server_process"})
    if not suites:
        sys.exit("Cargo reported no test binaries")
    failed = False
    with ThreadPoolExecutor(max_workers=3) as pool:
        runs = {
            pool.submit(subprocess.run, [path], stdout=subprocess.PIPE, stderr=subprocess.STDOUT): name
            for name, path in suites
        }
        for run in as_completed(runs):
            result = run.result()
            print(f"\n{runs[run]} ({result.args[0]})", flush=True)
            sys.stdout.buffer.write(result.stdout)
            sys.stdout.flush()
            if result.returncode:
                failed = True
    sys.exit(int(failed))


if __name__ == "__main__":
    main()
