"""Throughput of the release build, run with `make bench`.

A scenario is a number of publishers, subscribers and topics. Every scenario runs
with the same worker counts, so a row shows how that load scales. See bench.c for
how the topics are shared.

Only some scenarios:   python3 tests/bench.py -s 10,100,10 -s 100,100,1
Compare two binaries:  python3 tests/bench.py old/relay-release bin/relay-release

Runs are interleaved, so all worker counts and binaries see the same conditions.
The load generator uses up to 4 threads on the same machine, so results with many
workers are lower than what the server alone could do.
"""

import argparse
import os
import socket
import statistics
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = 18095
SIZE = 100
SECONDS = 0.7
REPEAT = 3
MAX_CLIENTS = 1023  # POLL_SIZE - 1, the limit without workers

MODES = {
    "no worker": ["--no-workers"],
    "1 worker": ["--workers", "1"],
    "2 workers": ["--workers", "2"],
    "4 workers": ["--workers", "4"],
    "8 workers": ["--workers", "8"],
}

# publishers, subscribers, topics
SCENARIOS = [
    (1, 1, 1),
    # more subscribers
    (1, 10, 1),
    (1, 100, 1),
    (1, 1000, 1),
    # more publishers
    (10, 10, 1),
    (100, 10, 1),
    # more topics
    (1, 100, 100),
    (10, 100, 10),
    (10, 100, 100),
    # all of them
    (100, 100, 100),
]


def scenario(text):
    try:
        publishers, subscribers, topics = map(int, text.split(","))
    except ValueError:
        raise argparse.ArgumentTypeError("expected publishers,subscribers,topics")
    if min(publishers, subscribers, topics) < 1 or topics > 10000:
        raise argparse.ArgumentTypeError("counts must be positive, at most 10000 topics")
    if publishers + subscribers > MAX_CLIENTS:
        raise argparse.ArgumentTypeError(f"at most {MAX_CLIENTS} clients in total")
    return publishers, subscribers, topics


def start(binary, mode):
    server = subprocess.Popen(
        [binary, "--port", str(PORT), *MODES[mode]],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(200):
        if server.poll() is not None:
            break
        try:
            socket.create_connection(("127.0.0.1", PORT), 1).close()
            time.sleep(0.05)
            return server
        except OSError:
            time.sleep(0.03)
    server.kill()
    server.wait()
    sys.exit(f"{binary} did not start")


def measure(binary, mode, counts):
    server = start(binary, mode)
    try:
        arguments = [PORT, *counts, SIZE, SECONDS]
        result = subprocess.run(
            [f"{ROOT}/bin/bench", *map(str, arguments)], stdout=subprocess.PIPE, text=True
        )
    finally:
        server.kill()
        server.wait()
    if result.returncode:
        sys.exit(f"bench failed: {counts}, {mode}")
    return float(result.stdout) / 1e6


def cell(results):
    median = statistics.median(results)
    spread = (max(results) - min(results)) / 2 / median * 100 if median else 0
    return f"{median:.2f} ±{spread:.0f}%"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binaries", nargs="*", default=[f"{ROOT}/bin/relay-release"])
    parser.add_argument("-s", "--scenario", type=scenario, action="append", metavar="P,S,T")
    options = parser.parse_args()
    binaries = options.binaries

    print(f"million messages received per second, {SIZE} bytes")
    print(f"median of {REPEAT} runs, ± is half of max - min\n")
    if len(binaries) > 1:
        for number, binary in enumerate(binaries, 1):
            print(f"  {number}: {binary}")
        print()

    label = "   " if len(binaries) > 1 else ""
    header = "".join(f"{mode:>14}" for mode in MODES)
    print(f"{label}{'publishers':>10} {'subscribers':>11} {'topics':>6}{header}", flush=True)

    for counts in options.scenario or SCENARIOS:
        results = {(b, mode): [] for b in range(len(binaries)) for mode in MODES}
        for _ in range(REPEAT):
            for mode in MODES:
                for b, binary in enumerate(binaries):
                    results[b, mode].append(measure(binary, mode, counts))

        for b in range(len(binaries)):
            label = f"{b + 1}: " if len(binaries) > 1 else ""
            cells = "".join(f"{cell(results[b, mode]):>14}" for mode in MODES)
            print(f"{label}{counts[0]:>10} {counts[1]:>11} {counts[2]:>6}{cells}", flush=True)


if __name__ == "__main__":
    main()
