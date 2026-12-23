"""End to end tests, run with `make test`.

Every scenario starts its own server with different options and sanitizers, then
runs a list of tests against it. Pass a word to run only matching scenarios or
tests: python3 tests/relay_test.py wildcard
"""

import ctypes
import glob
import os
import random
import selectors
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import sys
import threading
import time
from concurrent.futures import ProcessPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "lib", "test")
WINDOWS = os.name == "nt"
CC = os.environ.get("CC", "gcc" if WINDOWS else "clang")
FIRST_PORT = 18100
# for a client, long because the no_memory build is slow on purpose
TIMEOUT = 30

# gcc has no sanitizers on windows, there it is only a normal build
ASAN = [] if WINDOWS else ["-fsanitize=address,undefined"]
TSAN = ["-fsanitize=thread"]

BUILDS = {
    "asan": ASAN,
    "tsan": TSAN,
    "faults": ASAN + ["-DRELAY_TEST_FAULTS=1"],
    "faults_tsan": TSAN + ["-DRELAY_TEST_FAULTS=1"],
    "failing_restart": ASAN + ["-DRELAY_TEST_FAULTS=2"],
    "no_memory": ASAN + ["-DRELAY_TEST_NO_MEMORY"],
}


# --- client side ---


class Client:
    def __init__(self, server, *commands):
        self.server = server
        self.sock = socket.create_connection(("127.0.0.1", server.port), TIMEOUT)
        self.file = self.sock.makefile("rb")
        self.expect_ok()
        for command in commands:
            self.send(command)
            self.expect_ok()

    def send(self, *lines):
        self.sock.sendall("".join(line + "\n" for line in lines).encode())

    def raw(self, data):
        self.sock.sendall(data)

    def line(self):
        """One line without its ending, '' at the end of the stream."""
        return self.file.readline().decode().removesuffix("\n")

    def expect(self, *lines):
        for expected in lines:
            got = self.line()
            assert got == expected, f"expected {expected[:150]!r}, got {got[:150]!r}"

    def expect_ok(self, count=1):
        for _ in range(count):
            got = self.line()
            assert got.startswith("+OK "), f"expected +OK, got {got!r}"

    def expect_error(self, text=""):
        got = self.line()
        assert got.startswith("-ERR ") and text in got, f"expected error, got {got!r}"

    def expect_silence(self, seconds=0.05):
        # a timeout breaks the file object, so look at the socket
        self.sock.settimeout(seconds)
        try:
            data = self.sock.recv(100, socket.MSG_PEEK)
            raise AssertionError(f"expected nothing, got {data!r}")
        except (TimeoutError, BlockingIOError):
            pass
        finally:
            self.sock.settimeout(TIMEOUT)

    def is_closed(self, seconds=5):
        self.sock.settimeout(seconds)
        try:
            while self.sock.recv(4096):
                pass
            return True
        except ConnectionError:
            return True
        except TimeoutError:
            return False

    def close(self, reset=False):
        if reset:
            self.sock.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
        self.file.close()
        self.sock.close()


class Server:
    def __init__(self, binary, options, port, fd_limit=None, stderr=None):
        self.binary = binary
        self.options = options
        self.port = port
        command = [binary, "--port", str(port), *options]
        if fd_limit:
            command = ["/bin/sh", "-c", f'ulimit -n {fd_limit}; exec "$0" "$@"', *command]
        self.log = open(f"{OUT}/{port}.log", "w+")
        self.process = subprocess.Popen(
            command,
            stdout=subprocess.DEVNULL,
            stderr=stderr or self.log,
            # so that terminate is only for this one
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if WINDOWS else 0,
        )
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", port), 1).close()
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("server did not start")

    def client(self, *commands):
        return Client(self, *commands)

    def fd_count(self):
        pid = self.process.pid
        if WINDOWS:
            count = ctypes.c_ulong()
            handle = ctypes.c_void_p(int(self.process._handle))
            assert ctypes.windll.kernel32.GetProcessHandleCount(handle, ctypes.byref(count))
            return count.value
        if os.path.isdir(f"/proc/{pid}/fd"):
            return len(os.listdir(f"/proc/{pid}/fd"))
        out = subprocess.run(["lsof", "-nP", "-p", str(pid)], capture_output=True, text=True)
        return len(out.stdout.splitlines())

    def cpu_seconds(self):
        if WINDOWS:
            times = [ctypes.c_ulonglong() for _ in range(4)]
            handle = ctypes.c_void_p(int(self.process._handle))
            assert ctypes.windll.kernel32.GetProcessTimes(handle, *map(ctypes.byref, times))
            return (times[2].value + times[3].value) / 1e7
        out = subprocess.run(
            ["ps", "-o", "time=", "-p", str(self.process.pid)], capture_output=True, text=True
        )
        parts = out.stdout.strip().replace("-", ":").split(":")
        return sum(float(part) * 60**i for i, part in enumerate(reversed(parts)))

    def check_alive(self):
        topic = f"alive/{time.time_ns()}"
        subscriber = self.client(f"SUB {topic}")
        publisher = self.client(f"PUB {topic}")
        publisher.send(f"SEND {topic} ping")
        subscriber.expect(f"MSG {topic} ping")
        subscriber.close()
        publisher.close()

    def stop(self):
        """Returns what is wrong with the server, None if it is fine."""
        code = self.process.poll()
        self.process.kill()
        self.process.wait()
        self.log.seek(0)
        log = self.log.read()
        self.log.close()
        if code is not None:
            return f"server exited with {code}\n{log[-3000:]}"
        if "Sanitizer" in log or "runtime error" in log:
            return log[-3000:]
        return None


def run_threads(functions):
    """Runs all of them together and raises the first error."""
    errors = []

    def guard(function):
        try:
            function()
        except Exception as error:  # reported below
            errors.append(error)

    threads = [threading.Thread(target=guard, args=(f,)) for f in functions]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if errors:
        raise errors[0]


def settled_fd_count(server):
    """Workers can still be starting, and the last clients leaving."""
    count = -1
    while (now := server.fd_count()) != count:
        count = now
        time.sleep(0.2)
    return count


# mutexes of mingw open a handle when two threads want them for the first time,
# and keep it. test_handles_do_not_grow shows that these are not leaks.
EXTRA_HANDLES = 8 if WINDOWS else 0


def wait_for_fds(server, expected):
    for _ in range(40):
        count = server.fd_count()
        if expected <= count <= expected + EXTRA_HANDLES:
            return
        time.sleep(0.05)
    raise AssertionError(f"expected {expected} descriptors, got {count}")


# --- framing and commands ---


def test_alive(server):
    server.check_alive()


def test_many_lines_in_one_packet(server):
    subscriber = server.client("SUB one")
    publisher = server.client()
    publisher.send("PUB one", "SEND one a", "SEND one b")
    subscriber.expect("MSG one a", "MSG one b")


def test_one_line_in_many_packets(server):
    subscriber = server.client("SUB split")
    publisher = server.client()
    for byte in b"PUB split\r\nSEND split hello\n":
        publisher.raw(bytes([byte]))
        time.sleep(0.005)
    subscriber.expect("MSG split hello")


def test_incomplete_line_waits(server):
    subscriber = server.client("SUB half")
    publisher = server.client("PUB half")
    publisher.raw(b"SEND half fir")
    subscriber.expect_silence(0.3)
    publisher.raw(b"st\n")
    subscriber.expect("MSG half first")


def test_line_limit(server):
    subscriber = server.client("SUB t")
    publisher = server.client("PUB t")
    longest = "x" * (1023 - len("SEND t "))
    publisher.send("SEND t " + longest)
    subscriber.expect("MSG t " + longest)
    publisher.raw(b"y" * 1024)
    publisher.expect_error("too long")
    assert publisher.is_closed()


def test_command_errors(server):
    client = server.client()
    wrong = ["", "PUBX", "PUB", "SUB ", "SUB a b", "SEND x", "SUB " + "x" * 257]
    wrong += ["SUB a+", "SUB +a", "SUB a/#/b", "SUB a#", "SUB #a", "SUB ++", "SUB a/+b/c"]
    wrong += ["PUB a/+", "PUB #"]
    for command in wrong:
        client.send(command)
        client.expect_error()

    client.send("PUB t", "hello", "SENDx", "SEND t", "SEND other x", "SUB t")
    client.expect_ok()
    for text in ["expected SEND"] * 3 + ["not a publisher", "together"]:
        client.expect_error(text)

    subscriber = server.client("SUB t")
    subscriber.send("PUB t", "hey")
    subscriber.expect_error("together")
    subscriber.expect_error("wait for data")

    # data is passed as it is, it can be empty
    client.raw(b"SEND t  a b\r\nSEND t \n")
    subscriber.expect("MSG t  a b\r", "MSG t ")


# --- topics ---


def test_topics_are_separate(server):
    topics = [f"sep/{i}" for i in range(8)]
    subscribers = [(topic, server.client(f"SUB {topic}")) for topic in topics * 3]
    publishers = [(topic, server.client(f"PUB {topic}")) for topic in topics]
    for i in range(50):
        for topic, publisher in publishers:
            publisher.send(f"SEND {topic} {i}")
    for topic, subscriber in subscribers:
        subscriber.expect(*[f"MSG {topic} {i}" for i in range(50)])
    for _, subscriber in subscribers:
        subscriber.expect_silence(0.01)


def test_many_topics_in_one_connection(server):
    """Order is kept even when the topic changes in every line."""
    topics = [f"mix/{i}" for i in range(10)]
    publisher = server.client(*[f"PUB {topic}" for topic in topics])
    everything = server.client(*[f"SUB {topic}" for topic in topics], "SUB mix/3")
    some = server.client("SUB mix/1", "SUB mix/3")
    messages = [f"mix/{i * i % 10 if i % 3 else 3} {i}" for i in range(4000)]
    wanted = [m for m in messages if m.split()[0] in ("mix/1", "mix/3")]
    run_threads(
        [
            lambda: publisher.send(*["SEND " + m for m in messages]),
            lambda: everything.expect(*["MSG " + m for m in messages]),
            lambda: some.expect(*["MSG " + m for m in wanted]),
        ]
    )
    everything.expect_silence()


def test_no_topic_limit(server):
    names = [f"unlimited/{i % 97}/{i}" for i in range(20000)]
    subscriber, publisher = server.client(), server.client()
    for client, command in ((subscriber, "SUB"), (publisher, "PUB")):
        run_threads(
            [
                lambda: client.send(*[f"{command} {name}" for name in names]),
                lambda: client.expect_ok(len(names)),
            ]
        )
    run_threads(
        [
            lambda: publisher.send(*[f"SEND {name} v" for name in names]),
            lambda: subscriber.expect(*[f"MSG {name} v" for name in names]),
        ]
    )
    subscriber.close()
    publisher.close()
    server.check_alive()


def test_same_order_for_everybody(server):
    """Two publishers race, but all workers must agree on one order."""
    subscribers = [server.client("SUB order") for _ in range(6)]
    publishers = [server.client("PUB order") for _ in range(2)]
    received = [[] for _ in subscribers]

    def publish(k):
        for i in range(1500):
            publishers[k].send(f"SEND order {k}-{i}")

    def read(k):
        received[k] = [subscribers[k].line() for _ in range(3000)]

    run_threads(
        [lambda k=k: publish(k) for k in range(2)] + [lambda k=k: read(k) for k in range(6)]
    )
    assert all(lines == received[0] for lines in received)


def test_subscribed_after_the_answer(server):
    """What is published after +OK must arrive, while topics come and go."""

    def work(k):
        for i in range(60):
            command = ["SUB go/+/x", f"SUB go/{k % 3}/#", f"SUB go/{k % 3}/x"][i % 3]
            subscriber = server.client(command)
            publisher = server.client(f"PUB go/{k % 3}/x")
            publisher.send(f"SEND go/{k % 3}/x {k}.{i}")
            while subscriber.line() != f"MSG go/{k % 3}/x {k}.{i}":
                pass
            subscriber.close()
            publisher.close()

    run_threads([lambda k=k: work(k) for k in range(6)])


# --- wildcards ---


def matches(pattern, topic):
    """Independent from the matcher of the server."""
    levels = topic.split("/")
    for i, part in enumerate(pattern.split("/")):
        if part == "#":
            return True
        if i >= len(levels) or part not in ("+", levels[i]):
            return False
    return len(pattern.split("/")) == len(levels)


def test_wildcards_against_model(server):
    rand = random.Random(7)
    levels = ["a", "b", "ab", ""]

    def unique(make, count):
        found = []
        while len(found) < count:
            name = make()
            if name and name not in found:
                found.append(name)
        return found

    def topic():
        return "/".join(rand.choice(levels) for _ in range(rand.randint(1, 4)))

    def pattern():
        parts = [rand.choice(levels + ["+", "+"]) for _ in range(rand.randint(1, 4))]
        if rand.random() < 0.35:
            parts[-1] = "#"
        return "/".join(parts)

    topics = unique(topic, 60)
    publisher = server.client(*[f"PUB {name}" for name in topics])
    subscribers = []

    # routes are remembered by the server, so publish between subscribing
    for round_number in range(2):
        for _ in range(30):
            patterns = unique(pattern, rand.randint(1, 4))
            subscribers.append((patterns, server.client(*[f"SUB {p}" for p in patterns])))
        publisher.send(*[f"SEND {name} {round_number}" for name in topics])
        for patterns, subscriber in subscribers:
            for name in topics:
                if any(matches(p, name) for p in patterns):
                    subscriber.expect(f"MSG {name} {round_number}")
    for _, subscriber in subscribers:
        subscriber.expect_silence(0.01)


def test_random_clients_against_model(server):
    """Clients with random topics and wildcards come and go all the time."""
    rand = random.Random(11)
    topics = [f"x/{a}/{b}" for a in range(6) for b in range(6)]
    patterns = topics + [f"x/+/{i}" for i in range(6)] + [f"x/{i}/#" for i in range(6)]
    patterns += ["x/#", "#", "x/+/+"]
    clients, publishers = [], []

    for step in range(25):
        for _ in range(8):
            chosen = rand.sample(patterns, rand.randint(1, 12))
            clients.append((chosen, server.client(*[f"SUB {p}" for p in chosen])))
        for _ in range(5):
            clients.pop(rand.randrange(len(clients)))[1].close()

        chosen = rand.sample(topics, 8)
        publisher = server.client(*[f"PUB {name}" for name in chosen])
        publisher.send(*[f"SEND {name} {step}" for name in chosen])
        if step % 2:
            publisher.close()  # its topics can be deleted before delivery
        else:
            publishers.append(publisher)

        for subscribed, client in clients:
            for name in chosen:
                if any(matches(p, name) for p in subscribed):
                    client.expect(f"MSG {name} {step}")
    for _, client in clients:
        client.expect_silence(0.005)


# --- history ---


def test_no_history_by_default(server):
    publisher = server.client("PUB h")
    publisher.send("SEND h old", "x")
    publisher.expect_error()
    time.sleep(0.1)
    server.client("SUB h").expect_silence(0.2)


def test_last_three_messages(server):
    publisher = server.client("PUB h/a", "PUB h/b")
    publisher.send(*[f"SEND h/{'ab'[i % 2]} {i}" for i in range(10)], "x")
    publisher.expect_error()
    publisher.close()
    time.sleep(0.2)

    subscriber = server.client("SUB h/a")
    subscriber.expect("MSG h/a 4", "MSG h/a 6", "MSG h/a 8")
    subscriber.send("SUB h/a")  # already subscribed, history is not sent again
    subscriber.expect_ok()
    subscriber.expect_silence()

    everything = server.client("SUB h/#")
    everything.expect(*[f"MSG h/{'ab'[i % 2]} {i}" for i in range(4, 10)])

    server.client("PUB h/a").send("SEND h/a new")
    subscriber.expect("MSG h/a new")
    everything.expect("MSG h/a new")


def join_a_stream(server, full):
    """Clients join in the middle of a stream: no gap and no duplicate."""
    count = 20000
    topics = [i // 7 % 2 for i in range(count)]
    last = [max(i for i in range(count) if topics[i] == t) for t in (0, 1)]
    publisher = server.client("PUB j/0", "PUB j/1")

    def publish():
        for start in range(0, count, 20):
            publisher.send(*[f"SEND j/{topics[i]} {i}" for i in range(start, start + 20)])
            if start % 400 == 0:
                time.sleep(0.002)

    def read(k):
        time.sleep(0.04 * k)
        client = server.client()
        client.send(*(["SUB j/#"] if k % 2 else ["SUB j/0", "SUB j/1"]))
        received, order = ([], []), []
        while any(not r or r[-1] != last[t] for t, r in enumerate(received)):
            kind, topic, *rest = client.line().split()
            if kind == "MSG":
                received[int(topic[-1])].append(int(rest[0]))
                order.append(int(rest[0]))
        for topic, numbers in enumerate(received):
            first = 0 if full else numbers[0]
            assert numbers == [i for i in range(first, count) if topics[i] == topic]
        if k % 2:
            assert order == sorted(order)

    run_threads([publish] + [lambda k=k: read(k) for k in range(12)])


def test_join_with_short_history(server):
    join_a_stream(server, full=False)


def test_join_with_full_history(server):
    join_a_stream(server, full=True)


def test_unused_topics_are_deleted(server):
    """small limits: history of the last 5 unused topics is kept."""
    for i in range(9):
        publisher = server.client(f"PUB unused/{i}")
        publisher.send(f"SEND unused/{i} v", "x")
        publisher.expect_error()
        time.sleep(0.1)
        publisher.close()
        time.sleep(0.1)
    subscriber = server.client("SUB unused/#")
    subscriber.expect(*[f"MSG unused/{i} v" for i in range(4, 9)])
    subscriber.expect_silence()


def test_long_history_is_cut(server):
    """small limits: newest part is sent, client is not disconnected."""
    publisher = server.client("PUB long")
    publisher.send(*[f"SEND long {i:0900}" for i in range(300)], "x")
    publisher.expect_error()
    time.sleep(0.3)
    subscriber = server.client("SUB long")
    publisher.send("SEND long end")
    numbers = []
    while (line := subscriber.line()) != "MSG long end":
        numbers.append(int(line.split()[2]))
    assert numbers == list(range(300 - len(numbers), 300)), numbers
    assert 40 < len(numbers) < 60, len(numbers)


# --- storage. these start their own servers, the given one only has options ---


class Saved:
    """A server with a directory that can be restarted."""

    def __init__(self, server, history):
        self.given = server
        self.history = history
        self.path = f"{OUT}/data-{server.port}"
        shutil.rmtree(self.path, ignore_errors=True)
        self.start()

    running = []

    def start(self):
        options = [*self.given.options, "--history", str(self.history), "--data", self.path]
        self.server = Server(self.given.binary, options, self.given.port + 50)
        self.running.append(self.server)

    def terminate(self):
        """Clean exit, everything must be on disk."""
        process = self.server.process
        process.send_signal(signal.CTRL_BREAK_EVENT if WINDOWS else signal.SIGTERM)
        code = process.wait(20)
        self.server.log.seek(0)
        log = self.server.log.read()
        self.server.log.close()
        # the one for windows is STATUS_CONTROL_C_EXIT
        assert code == (0xC000013A if WINDOWS else -signal.SIGTERM), f"exited with {code}\n{log[-3000:]}"
        assert "Sanitizer" not in log and "runtime error" not in log, log[-3000:]
        return log

    def crash(self):
        problem = self.server.stop()
        assert problem is None, problem

    def publish(self, topic, messages):
        """Returns after the server handled all of them."""
        publisher = self.server.client(f"PUB {topic}")
        publisher.send(*[f"SEND {topic} {message}" for message in messages], "x")
        publisher.expect_error()
        publisher.close()

    def expect(self, topic, *lines):
        subscriber = self.server.client(f"SUB {topic}")
        subscriber.expect(*[f"MSG {line}" for line in lines])
        subscriber.expect_silence()
        subscriber.close()

    def files(self):
        return sorted(name for name in os.listdir(self.path) if name not in ("lock", "clean"))

    def wait_for_files(self, count):
        for _ in range(100):
            if len(self.files()) == count and not any(".tmp" in f for f in self.files()):
                return
            time.sleep(0.05)
        raise AssertionError(self.files())


def test_history_after_restart(server):
    saved = Saved(server, 3)
    for i in range(10):
        saved.publish(f"s/{'ab'[i % 2]}", [i])
    for _ in range(3):
        saved.terminate()
        saved.start()
        saved.expect("s/a", "s/a 4", "s/a 6", "s/a 8")
        # order of different topics is also the same
        saved.expect("s/#", *[f"s/{'ab'[i % 2]} {i}" for i in range(4, 10)])
    saved.publish("s/a", ["new"])
    saved.expect("s/#", "s/b 5", "s/a 6", "s/b 7", "s/a 8", "s/b 9", "s/a new")
    saved.terminate()


def test_last_messages_before_exit(server):
    """SIGTERM right after publishing."""
    saved = Saved(server, 100000)
    for turn in range(3):
        saved.publish("exit", [f"{turn}.{i}" for i in range(5000)])
        saved.terminate()
        saved.start()
    saved.expect("exit", *[f"exit {t}.{i}" for t in range(3) for i in range(5000)])
    saved.terminate()


def test_smaller_history_after_restart(server):
    saved = Saved(server, 10)
    saved.publish("size", range(10))
    saved.terminate()
    saved.history = 2
    saved.start()
    saved.expect("size", "size 8", "size 9")
    saved.terminate()


def test_history_after_crash(server):
    """SIGKILL during a stream: no hole, and only the newest can be missing."""
    saved = Saved(server, 100000)
    sent = 0
    expected_start = 0
    for turn in range(6):
        subscriber = saved.server.client("SUB crash/live")
        for _ in range(sent - expected_start):
            subscriber.line()
        publisher = saved.server.client("PUB crash/live", "PUB crash/other")
        end = time.time() + 0.3 + random.random() / 2
        received = []  # when, how many
        while time.time() < end:
            for i in range(sent, sent + 50):
                publisher.send(f"SEND crash/live {i}", f"SEND crash/other {i}")
            subscriber.expect(*[f"MSG crash/live {i}" for i in range(sent, sent + 50)])
            sent += 50
            received.append((time.time(), sent))
            time.sleep(0.004)  # all turns together must fit into history
        old = [count for when, count in received if when < time.time() - 0.25]
        saved.crash()
        saved.start()

        reader = saved.server.client("SUB crash/live")
        saved.publish("crash/live", [f"end{turn}"])
        numbers = []
        while (line := reader.line()) != f"MSG crash/live end{turn}":
            if " end" not in line:
                numbers.append(int(line.split()[2]))
        hole = next((n for i, n in enumerate(numbers) if i != n), None)
        assert hole is None, f"hole before {hole}, {len(numbers)} lines, {sent} sent, turn {turn}"
        assert len(numbers) >= max(old, default=0), f"{len(numbers)} lines, {old[-1]} were old, turn {turn}"
        sent = len(numbers)
        # the ends of the earlier turns are in history too
        expected_start = -(turn + 1)
    saved.crash()


def test_snapshots(server):
    """small log: old files are deleted, nothing is lost or repeated."""
    saved = Saved(server, 50)
    model = {}
    number = 0
    for _ in range(4):
        for _ in range(60):
            topic = f"snap/{random.randrange(40)}"
            messages = [f"{number + i} {'x' * random.randrange(300)}" for i in range(20)]
            number += len(messages)
            saved.publish(topic, messages)
            model[topic] = (model.get(topic, []) + messages)[-50:]
        assert len(saved.files()) <= 4, saved.files()
        random.choice([saved.terminate, lambda: (time.sleep(0.3), saved.crash())])()
        saved.start()
        for topic, messages in model.items():
            saved.expect(topic, *[f"{topic} {message}" for message in messages])
        saved.wait_for_files(2)
    size = sum(os.path.getsize(f"{saved.path}/{name}") for name in saved.files())
    assert size < 2000 * 400, size
    saved.terminate()


def test_snapshot_with_new_topics(server):
    """Many topics are created while snapshots are taken."""
    saved = Saved(server, 2)
    count = 6000
    names = [f"grow/{i}" for i in range(count)]

    def publish(part):
        for start in range(part, count, 400):
            chosen = names[start : start + 100]
            publisher = saved.server.client()
            publisher.send(*[f"PUB {n}" for n in chosen], *[f"SEND {n} v" for n in chosen], "x")
            publisher.expect_ok(len(chosen))
            publisher.expect_error()
            publisher.close()

    run_threads([lambda part=part: publish(part) for part in range(0, 400, 100)])
    saved.terminate()
    saved.start()
    subscriber = saved.server.client("SUB grow/#")
    got = [subscriber.line() for _ in range(count)]
    assert sorted(got) == sorted(f"MSG {n} v" for n in names)
    subscriber.expect_silence()
    saved.terminate()


def test_unused_topics_after_restart(server):
    """small log: the newest topics are the ones that stay."""
    saved = Saved(server, 3)
    for i in range(30):
        saved.publish(f"unused/{i}", ["v" * 100])
        time.sleep(0.02)
    for _ in range(2):
        time.sleep(0.2)
        saved.terminate()
        saved.start()
        saved.expect("unused/#", *[f"unused/{i} {'v' * 100}" for i in range(25, 30)])
    saved.terminate()


def test_slow_disk(server):
    """small disk buffer: a snapshot repairs what could not be written."""
    saved = Saved(server, 200)
    for turn in range(3):
        saved.publish("slow", [f"{turn} {i} {'x' * 100}" for i in range(3000)])
        saved.publish("slow/2", [turn])
        saved.terminate()
        saved.start()
        saved.expect("slow", *[f"slow {turn} {i} {'x' * 100}" for i in range(2800, 3000)])
        saved.expect("slow/2", *[f"slow/2 {i}" for i in range(turn + 1)])
    saved.terminate()


def test_disk_fails_for_a_while(server):
    """small log: publishing continues, and everything is saved later."""
    if os.geteuid() == 0:
        print("test_disk_fails_for_a_while is skipped, root can write everywhere")
        return
    saved = Saved(server, 100)
    saved.publish("disk", ["first"])
    os.chmod(saved.path, 0o500)
    try:
        for i in range(100):
            saved.publish("disk", [f"{i} {'x' * 500}"])
        time.sleep(0.3)
        saved.server.check_alive()
        before = saved.server.cpu_seconds()
        time.sleep(0.5)
        assert saved.server.cpu_seconds() - before < 0.2
    finally:
        os.chmod(saved.path, 0o700)
    time.sleep(3.5)
    saved.crash()
    with open(f"{OUT}/{saved.server.port}.log") as log:
        text = log.read()
    assert "not being saved" in text and "saved again" in text, text
    saved.start()
    saved.expect("disk", *[f"disk {i} {'x' * 500}" for i in range(100)])
    saved.terminate()


def test_damaged_files(server):
    saved = Saved(server, 100)
    saved.publish("damaged", range(10))
    time.sleep(0.1)
    saved.publish("damaged", range(10, 20))
    saved.terminate()
    log = f"{saved.path}/{saved.files()[-1]}"
    with open(log, "rb") as file:
        whole = file.read()

    def load(content, expected, message):
        for name in saved.files():
            os.remove(f"{saved.path}/{name}")
        with open(f"{saved.path}/log-1", "wb") as file:
            file.write(content)
        saved.start()
        saved.expect("damaged", *[f"damaged {i}" for i in range(expected)])
        saved.wait_for_files(3 if message == "is damaged" else 2)
        assert (message or "storage") in saved.terminate() or message is None
        # what could be read is still there without the old file
        saved.start()
        saved.expect("damaged", *[f"damaged {i}" for i in range(expected)])
        saved.terminate()

    load(whole, 20, None)
    load(whole[:-5], 10, "not complete")
    load(whole + b"\1\2\3", 20, "not complete")
    load(whole[:-5] + b"X" + whole[-4:], 10, "is damaged")
    load(whole + bytes(4096), 20, "is damaged")
    load(b"this is not a log file at all, but it is long", 0, "is damaged")
    load(b"", 0, None)


def test_directory_errors(server):
    saved = Saved(server, 3)
    common = [saved.given.binary, "--port", str(server.port + 40), "--no-workers"]

    def fails(*options, text):
        result = subprocess.run([*common, *options], capture_output=True, text=True, timeout=10)
        assert result.returncode == 1 and text in result.stderr, result

    fails("--history", "3", "--data", saved.path, text="used by another server")
    fails("--history", "3", "--data", f"{saved.path}/no/such", text="No such file")
    fails("--history", "3", "--data", saved.given.binary,
          text="No such file" if WINDOWS else "Not a directory")
    fails("--data", saved.path, text="needs --history")
    fails("--history", "3", "--block-size", "2048", "--line-size", "1024", text="--block-size")
    fails("--port", "70000", text="invalid option")
    saved.server.check_alive()
    saved.terminate()


def test_saving_uses_no_idle_cpu(server):
    saved = Saved(server, 3)
    saved.publish("idle", range(100))
    time.sleep(1.5)
    test_idle_uses_no_cpu(saved.server)
    saved.terminate()


# --- sequence numbers, resuming and acknowledgements ---


class Resuming:
    """A subscriber that continues where it was."""

    def __init__(self, topic):
        self.topic = topic
        self.position = 0
        self.received = []
        self.client = None

    def connect(self, server):
        """Returns True if server says that something can be missing."""
        self.client = server.client("SEQ")
        self.client.send(f"SUB {self.topic} FROM {self.position}")
        ok, sequence, state = self.client.line().split()
        assert ok == "+OK" and state in ("gap", "complete"), (ok, state)
        self.joined = int(sequence)
        return state == "gap"

    def read(self):
        line = self.client.line()
        kind, sequence, topic, data = line.split(" ", 3)
        assert kind == "MSG" and int(sequence) > self.position, (line, self.position)
        self.position = int(sequence)
        self.received.append(data)
        return data

    def disconnect(self):
        self.client.close(reset=random.random() < 0.5)


def test_sync(server):
    client = server.client()
    client.send("SYNC before")
    client.expect("+OK before")
    subscriber = server.client("SUB sync")
    client.send("PUB sync", "SEND sync 1", "SEND sync 2", "SYNC a", "SEND sync 3", "SYNC b")
    client.expect_ok()
    client.expect("+OK a", "+OK b")
    subscriber.expect("MSG sync 1", "MSG sync 2", "MSG sync 3")
    subscriber.send("SYNC " + "x" * 32, "SYNC " + "x" * 33, "SYNC ", "SYNC a b")
    subscriber.expect("+OK " + "x" * 32)
    for _ in range(3):
        subscriber.expect_error()


def test_sequence_commands(server):
    client = server.client("SEQ")
    for bad in ["x", "-1", "1x", "", "1 2", "9" * 20]:
        client.send(f"SUB s/a FROM {bad}")
        client.expect_error("FROM")
    client.send("SUB s/a TO 3", "SUB s/a", "SUB s/a", "SUB s/+", "SEQ")
    client.expect_error("FROM")
    first = client.line().split()
    assert client.line().split() == first and first[2] == "complete", first
    client.expect_ok()
    client.expect_error()

    # one that did not ask for the numbers gets the usual lines
    plain = server.client("SUB s/a")
    plain.send("SUB s/b FROM 1")
    plain.expect_error("character")
    publisher = server.client("PUB s/a", "PUB s/b")
    publisher.send("SEND s/a 1", "SEND s/a 2", "SEND s/b 3", "SYNC x")
    publisher.expect("+OK x")
    plain.expect("MSG s/a 1", "MSG s/a 2")
    base = int(client.line().split()[1])
    assert base > int(first[1])
    client.expect(f"MSG {base + 1} s/a 2", f"MSG {base + 2} s/b 3")


def test_numbers_change_length(server):
    """Every line of big blocks has the right number."""
    client = server.client("SEQ")
    client.send("SUB numbers")
    before = int(client.line().split()[1])
    publisher = server.client("PUB numbers")
    count = 20000
    publisher.send(*[f"SEND numbers {i}" for i in range(count)])
    first = int(client.line().split()[1])
    assert first > before
    client.expect(*[f"MSG {first + i} numbers {i}" for i in range(1, count)])


def test_resume_without_history(server):
    subscriber = Resuming("none")
    assert not subscriber.connect(server)
    subscriber.position = subscriber.joined
    subscriber.disconnect()
    assert subscriber.connect(server), "nothing is kept, so it can be missing"


def stream_with_disconnects(server, topic, publish_topics, count):
    """Returns the subscriber and how many times it was told about a gap."""
    subscriber = Resuming(topic)
    subscriber.connect(server)
    subscriber.position = subscriber.joined
    gaps = []

    def publish():
        publisher = server.client(*[f"PUB {t}" for t in publish_topics])
        for start in range(0, count, 50):
            publisher.send(
                *[
                    f"SEND {publish_topics[i % len(publish_topics)]} {i}"
                    for i in range(start, start + 50)
                ],
                f"SYNC {start}",
            )
            publisher.expect(f"+OK {start}")
            time.sleep(0.001)
        publisher.send(f"SEND {publish_topics[0]} end")

    def receive():
        while True:
            for _ in range(random.randrange(1, 800)):
                if subscriber.read() == "end":
                    return
            subscriber.disconnect()
            time.sleep(random.random() / 20)
            if subscriber.connect(server):
                gaps.append(len(subscriber.received))

    run_threads([publish, receive])
    return subscriber, gaps


def test_resume_a_stream(server):
    """Everything is in history: nothing is lost, repeated or reported."""
    for topic, topics in ("r/a", ["r/a"]), ("w/#", ["w/a", "w/b", "w/c"]):
        subscriber, gaps = stream_with_disconnects(server, topic, topics, 10000)
        assert subscriber.received == [str(i) for i in range(10000)] + ["end"]
        assert not gaps, gaps


def test_resume_with_short_history(server):
    """Something is lost, and every loss is reported."""
    subscriber, gaps = stream_with_disconnects(server, "g/a", ["g/a"], 10000)
    numbers = [int(i) for i in subscriber.received[:-1]]
    holes = [i for i in range(1, len(numbers)) if numbers[i] != numbers[i - 1] + 1]
    assert holes, "test is too slow to lose anything"
    assert set(holes) <= set(gaps), (holes, gaps)


def test_gap_of_a_deleted_topic(server):
    """small limits: topics are deleted with their history."""
    subscriber = Resuming("del/#")
    subscriber.connect(server)
    subscriber.position = subscriber.joined
    subscriber.disconnect()
    for i in range(30):
        publisher = server.client(f"PUB del/{i}")
        publisher.send(f"SEND del/{i} v", "SYNC x")
        publisher.expect("+OK x")
        publisher.close()
    time.sleep(0.2)
    assert subscriber.connect(server)


def test_history_cut_is_a_gap(server):
    """small limits: history is longer than what one client can get."""
    subscriber = Resuming("cut")
    subscriber.connect(server)
    subscriber.position = subscriber.joined
    subscriber.disconnect()
    publisher = server.client("PUB cut")
    publisher.send(*[f"SEND cut {i:0900}" for i in range(300)], "SYNC x")
    publisher.expect("+OK x")
    assert subscriber.connect(server)
    first = int(subscriber.read())
    for i in range(first + 1, 300):
        assert int(subscriber.read()) == i


def test_resume_after_restart(server):
    saved = Saved(server, 100)
    subscriber = Resuming("restart")
    subscriber.connect(saved.server)
    subscriber.position = subscriber.joined
    for turn in range(3):
        saved.publish("restart", range(10))
        for i in range(5):
            assert subscriber.read() == str(i)
        saved.terminate()
        saved.start()
        assert not subscriber.connect(saved.server), "clean exit, nothing is missing"
        for i in range(5, 10):
            assert subscriber.read() == str(i)

    # these are not in history anymore
    position = subscriber.position
    saved.publish("restart", range(150))
    saved.terminate()
    saved.start()
    late = Resuming("restart")
    late.position = position
    assert late.connect(saved.server)
    assert late.read() == "50"

    # it cannot know what was lost, and numbers must not be used again
    subscriber.connect(saved.server)
    while subscriber.read() != "149":
        pass
    before = subscriber.position
    saved.crash()
    saved.start()
    assert subscriber.connect(saved.server)
    saved.publish("restart", ["new"])
    subscriber.read()
    assert subscriber.position > before + 2**20, "numbers of lost messages can be repeated"
    saved.terminate()


def test_unknown_position(server):
    """From another server, or the clock went back."""
    subscriber = Resuming("future")
    subscriber.position = 9 * 10**18
    assert subscriber.connect(server)
    subscriber.disconnect()
    subscriber.position = 5
    assert subscriber.connect(server)


def test_acknowledged_is_saved(server):
    """SIGTERM during a stream: everything with an answer is on disk."""
    saved = Saved(server, 100000)
    total = 0
    for _ in range(4):
        publisher = saved.server.client("PUB ack")
        acknowledged = total

        def publish():
            nonlocal acknowledged
            number = total
            try:
                while True:
                    publisher.send(*[f"SEND ack {number + i}" for i in range(20)], f"SYNC {number}")
                    if publisher.line() != f"+OK {number}":
                        return
                    number += 20
                    acknowledged = number
                    time.sleep(0.001)  # all turns together must fit into history
            except OSError:
                pass

        thread = threading.Thread(target=publish)
        thread.start()
        time.sleep(0.3)
        saved.terminate()
        thread.join()
        saved.start()
        reader = saved.server.client("SUB ack")
        reader.send("SYNC end")
        numbers = []
        while (line := reader.line()) != "+OK end":
            numbers.append(int(line.split()[2]))
        assert numbers == list(range(len(numbers))), (len(numbers), numbers[:1], acknowledged)
        assert len(numbers) >= acknowledged > total, (len(numbers), acknowledged)
        total = len(numbers)
    saved.terminate()


# --- load and connections ---


def test_stream(server):
    subscriber = server.client("SUB stream")
    publisher = server.client("PUB stream")
    run_threads(
        [
            lambda: publisher.send(*[f"SEND stream {i}" for i in range(3000)]),
            lambda: subscriber.expect(*[f"MSG stream {i}" for i in range(3000)]),
        ]
    )


def test_lines_of_every_size(server):
    """Topics change after one line or after hundreds, so reads grow and shrink."""
    rng = random.Random(7)
    topics = ["size/a", "size/b", "size/c"]
    sent = {topic: [] for topic in topics}
    lines = []
    while len(lines) < 6000:
        topic = rng.choice(topics)
        for _ in range(rng.choice([1, 1, 2, 30, 400])):
            space = 1023 - len(f"SEND {topic} ")
            size = rng.choice([1, rng.randint(1, 60), rng.randint(1, space), space])
            data = f"{len(lines)}-".ljust(size, "x")[:size]
            sent[topic].append(f"MSG {topic} {data}")
            lines.append(f"SEND {topic} {data}")

    publisher = server.client(*[f"PUB {topic}" for topic in topics])
    subscribers = [(server.client(f"SUB {topic}"), sent[topic]) for topic in topics]
    for client in [publisher] + [client for client, _ in subscribers]:
        client.sock.settimeout(60)
    run_threads(
        [lambda c=c, e=e: c.expect(*e) for c, e in subscribers]
        + [lambda: publisher.send(*lines)]
    )
    for client, _ in subscribers:
        client.expect_silence()


def test_long_line_after_many_lines(server):
    subscriber = server.client("SUB before")
    publisher = server.client("PUB before")
    count = 3000
    block = "".join(f"SEND before {i} {'x' * 50}\n" for i in range(count)).encode()
    # reads are big when the long line comes, and it has an end this time
    publisher.raw(block + b"SEND before " + b"y" * 1100 + b"\nSEND before after\n")
    subscriber.expect(*[f"MSG before {i} {'x' * 50}" for i in range(count)])
    publisher.expect_error("too long")
    assert publisher.is_closed()
    subscriber.expect_silence()


def test_kernel_keeps_little_for_a_slow_client(server):
    """Memory of the sockets is shared by the whole machine on macos."""
    if sys.platform != "darwin":
        return
    subscriber, publisher = server.client("SUB lazy"), server.client("PUB lazy")
    line = "SEND lazy " + "x" * 1000
    for _ in range(20):
        publisher.send(*[line] * 200)
    port = subscriber.sock.getsockname()[1]
    time.sleep(0.3)
    command = ["lsof", "-nP", "-a", "-p", str(server.process.pid), "-iTCP", "-Tq"]
    output = subprocess.run(command, capture_output=True, text=True).stdout
    # ... TCP 127.0.0.1:18100->127.0.0.1:50000 (QR=0 QS=65536)
    waiting = [
        int(row.rsplit("QS=", 1)[1].rstrip(")"))
        for row in output.splitlines()
        if f":{port} (" in row
    ]
    assert len(waiting) == 1, waiting
    assert 0 < waiting[0] <= 64 * 1024, waiting
    subscriber.sock.settimeout(30)
    subscriber.expect(*["MSG" + line[4:]] * 4000)


def load(server, publisher_count, message_count, subscriber_count):
    """Publishers leave right after sending, nothing can be lost."""
    padding = "x" * 960
    subscribers = [server.client("SUB load") for _ in range(subscriber_count)]

    def publish(k):
        publisher = server.client("PUB load")
        publisher.sock.settimeout(60)
        for i in range(message_count):
            publisher.send(f"SEND load {k} {i} {padding}")
        publisher.close()

    def read(subscriber):
        subscriber.sock.settimeout(60)
        following = [0] * publisher_count
        for _ in range(publisher_count * message_count):
            _, _, k, i, rest = subscriber.line().split()
            assert int(i) == following[int(k)] and rest == padding
            following[int(k)] += 1

    run_threads(
        [lambda s=s: read(s) for s in subscribers]
        + [lambda k=k: publish(k) for k in range(publisher_count)]
    )
    server.check_alive()


def test_many_publishers(server):
    load(server, 20, 2500, 1)


def test_many_to_many(server):
    load(server, 12, 800, 8)


def test_slow_subscriber_is_dropped(server):
    slow = server.client("SUB slow")
    good = server.client("SUB slow")
    before = server.fd_count()
    publisher = server.client("PUB slow")
    publisher.sock.settimeout(60)
    line = "slow " + "x" * 1000
    count = 14000
    received = [0]

    def publish():
        for i in range(count):
            publisher.send("SEND " + line)
            # the good one is never behind more than a quarter of the limit
            deadline = time.time() + TIMEOUT
            while i - received[0] > 2000 and time.time() < deadline:
                time.sleep(0.001)

    def read():
        good.sock.settimeout(60)
        for i in range(count):
            good.expect("MSG " + line)
            received[0] = i + 1

    run_threads([publish, read])
    wait_for_fds(server, before)  # publisher came, slow one is gone
    # one handle is not enough to notice it on windows
    assert not WINDOWS or slow.is_closed()
    slow.close()
    server.check_alive()


def test_many_drops_in_one_broadcast(server):
    """small limits: some subscribers of the same topic are dropped."""
    subscribers = [server.client("SUB drop") for _ in range(12)]
    slow = {0, 3, 4, 10, 11}
    publisher = server.client("PUB drop")
    padding = "z" * 900
    good = [k for k in range(12) if k not in slow]
    received = dict.fromkeys(good, 0)

    def publish():
        for i in range(6000):
            publisher.send(f"SEND drop {i} {padding}")
            # good ones are never behind more than what the server keeps
            deadline = time.time() + TIMEOUT
            while i - min(received.values()) > 50 and time.time() < deadline:
                time.sleep(0.001)

    def read(k):
        for i in range(6000):
            subscribers[k].expect(f"MSG drop {i} {padding}")
            received[k] = i + 1

    run_threads([publish] + [lambda k=k: read(k) for k in good])
    assert all(subscribers[k].is_closed() for k in slow)
    server.check_alive()


def test_busy_topic_does_not_delay_others(server):
    """Counts what is delivered while a message of another topic waits.

    It is the length of the queues, so the speed of the machine is not important.
    """
    subscribers = [server.client("SUB busy") for _ in range(24)]
    publishers = [server.client("PUB busy") for _ in range(24)]
    subscriber, publisher = server.client("SUB calm"), server.client("PUB calm")
    block = b"SEND busy " + b"x" * 90 + b"\n"
    stop = threading.Event()
    received = [0]
    waited = []

    def publish(client):
        client.sock.settimeout(60)
        while not stop.is_set():
            client.raw(block * 500)

    def read():
        with selectors.DefaultSelector() as selector:
            for client in subscribers:
                selector.register(client.sock, selectors.EVENT_READ, client)
            # publishers can be blocked in the last send, read until they finish
            while not stop.is_set() or selector.select(0.5):
                for key, _ in selector.select(0.1):
                    data = key.fileobj.recv(1 << 18)
                    assert data, "a subscriber is disconnected"
                    if key.data is subscribers[0]:
                        received[0] += len(data)

    def measure():
        try:
            time.sleep(0.5)
            subscriber.sock.settimeout(30)
            for _ in range(30):
                before = received[0]
                publisher.send("SEND calm x")
                subscriber.expect("MSG calm x")
                waited.append(received[0] - before)
                time.sleep(0.01)
        finally:
            stop.set()

    run_threads([lambda c=c: publish(c) for c in publishers] + [read, measure])
    assert received[0] > 1 << 20, received
    # it is 200-400 KB, and more than 1000 KB if MAILBOX_MAX is 256 KB
    assert statistics.median(waited) < 650_000, sorted(waited)


def test_reset_connections(server):
    publisher = server.client("PUB reset")
    before = settled_fd_count(server)
    for _ in range(5):
        for subscriber in [server.client("SUB reset") for _ in range(6)]:
            publisher.send("SEND reset a")
            subscriber.close(reset=True)
            publisher.send("SEND reset b")
    wait_for_fds(server, before)
    server.check_alive()


def test_idle_uses_no_cpu(server):
    keep = [server.client("SUB idle") for _ in range(3)]
    time.sleep(0.3)
    before = server.cpu_seconds()
    time.sleep(2)
    used = server.cpu_seconds() - before
    assert used < 0.1, f"{used} seconds of cpu with {len(keep)} idle clients"


def test_many_wildcards_leave_together(server):
    """Cleaning up after one client must not stop the others."""
    leaving = server.client()
    count = 20000
    run_threads(
        [
            lambda: leaving.send(*[f"SUB leave/{i}/#" for i in range(count)]),
            lambda: leaving.expect_ok(count),
        ]
    )
    subscriber, publisher = server.client("SUB ping"), server.client("PUB ping")
    leaving.close()

    slowest, end = 0, time.monotonic() + 1
    while (start := time.monotonic()) < end:
        publisher.send("SEND ping x")
        subscriber.expect("MSG ping x")
        slowest = max(slowest, time.monotonic() - start)
        time.sleep(0.001)
    assert slowest < 0.4, f"others waited for {slowest} seconds"


def test_nobody_reads_the_log(server):
    """Log goes to a full pipe: lines are dropped, clients do not notice it."""
    read_end, write_end = os.pipe()
    os.set_blocking(write_end, False)
    for size in (4096, 1):
        try:
            while True:
                os.write(write_end, b"x" * size)
        except BlockingIOError:
            pass
    os.set_blocking(write_end, True)

    other = Server(server.binary, server.options, server.port + 50, stderr=write_end)
    os.close(write_end)
    try:
        for _ in range(20):
            other.client().close(reset=True)
        other.check_alive()

        # after somebody reads it, the next line also tells what is missing
        os.set_blocking(read_end, False)
        log = b""
        for _ in range(50):
            try:
                log += os.read(read_end, 1 << 20)
            except BlockingIOError:
                pass
            if b"log lines dropped" in log:
                break
            other.client().close(reset=True)
            time.sleep(0.02)
        assert b"log lines dropped" in log, log[-200:]
    finally:
        problem = other.stop()
        os.close(read_end)
    assert problem is None, problem


def test_capacity(server):
    """small limit with 2 workers: 3 clients for each of them."""

    def try_client():
        try:
            return server.client()
        except (AssertionError, OSError):
            return None

    time.sleep(0.2)
    clients = [try_client() for _ in range(9)]
    assert [c is not None for c in clients] == [True] * 6 + [False] * 3
    for client in clients[:6]:
        client.close()
    time.sleep(0.3)
    for _ in range(20):
        server.check_alive()
        time.sleep(0.05)


def test_no_descriptors_left(server):
    """Server has a small descriptor limit: no busy loop, and it recovers."""
    clients = [socket.create_connection(("127.0.0.1", server.port), 5) for _ in range(40)]
    time.sleep(0.5)
    before = server.cpu_seconds()
    time.sleep(2)
    used = server.cpu_seconds() - before
    for client in clients:
        client.close()
    time.sleep(0.6)
    assert used < 0.2, f"{used} seconds of cpu"
    server.check_alive()


# --- failing workers, only with the faults builds ---


def test_one_worker_fails(server):
    """3 workers: only the clients of the failed one are disconnected."""
    before = settled_fd_count(server)
    for _ in range(8):
        clients = [server.client("SUB all") for _ in range(9)]
        victim = clients[0]
        victim.send("SUB kill")
        victim.expect_ok()
        killer = server.client("PUB kill")
        killer.send("SEND kill KILLME")
        assert victim.is_closed()
        time.sleep(0.15)

        new = [server.client("SUB all") for _ in range(4)]
        publisher = server.client("PUB all")
        publisher.send("SEND all after")
        for client in new:
            client.expect("MSG all after")

        survivors = 0
        for client in clients[1:]:
            try:
                survivors += client.line() == "MSG all after"
            except ConnectionError:
                pass
        assert survivors == 6, survivors
        for client in clients + new + [killer, publisher]:
            client.close()
        time.sleep(0.1)
    wait_for_fds(server, before)


def test_handles_do_not_grow(server):
    """The same thing again and again, only the first ones can open something."""

    def round():
        for _ in range(4):
            clients = [server.client("SUB again") for _ in range(20)]
            server.client("SUB kill")
            server.client("PUB kill").send("SEND kill KILLME")
            time.sleep(0.15)
            for client in clients:
                client.close(reset=True)
        time.sleep(0.2)
        return settled_fd_count(server)

    round()
    counts = [round() for _ in range(4)]
    # one leak in every restart is 12 between the first and the last
    assert counts[-1] - counts[0] <= 3, counts


def test_all_workers_fail(server):
    for _ in range(5):
        clients = [server.client("SUB everybody") for _ in range(6)]
        server.client("PUB everybody").send("SEND everybody KILLME")
        assert all(client.is_closed() for client in clients)
        server.check_alive()
        time.sleep(0.1)


def test_worker_fails_under_load(server):
    """Clients of the other workers do not lose anything."""
    count = 6000
    subscribers = [server.client("SUB busy") for _ in range(3)]
    subscribers[0].send("SUB victim")
    subscribers[0].expect_ok()
    publishers = [server.client("PUB busy") for _ in range(3)]
    killer = server.client("PUB victim")
    failed = set()
    received = [[[], [], []] for _ in range(3)]

    def publish(k):
        try:
            for start in range(0, count, 10):
                publishers[k].send(*[f"SEND busy {k} {i}" for i in range(start, start + 10)])
                time.sleep(0.0005)
        except OSError:
            failed.add(k)

    def read(k):
        subscribers[k].sock.settimeout(3)
        try:
            while line := subscribers[k].line():
                _, _, publisher, i = line.split()
                received[k][int(publisher)].append(int(i))
        except OSError:
            pass  # stream is over or this is the victim

    def kill():
        time.sleep(0.15)
        killer.send("SEND victim KILLME")

    run_threads(
        [kill] + [lambda k=k: publish(k) for k in range(3)] + [lambda k=k: read(k) for k in range(3)]
    )
    assert len(failed) == 1, failed
    for k in (1, 2):
        for publisher, numbers in enumerate(received[k]):
            expected = len(numbers) if publisher in failed else count
            assert numbers == list(range(expected))
    server.check_alive()


# --- scenarios ---

BASIC = [
    test_alive,
    test_many_lines_in_one_packet,
    test_one_line_in_many_packets,
    test_incomplete_line_waits,
    test_line_limit,
    test_long_line_after_many_lines,
    test_command_errors,
    test_topics_are_separate,
    test_many_topics_in_one_connection,
    test_no_topic_limit,
    test_same_order_for_everybody,
    test_subscribed_after_the_answer,
    test_lines_of_every_size,
    test_sync,
    test_sequence_commands,
    test_numbers_change_length,
]
MORE = [
    test_wildcards_against_model,
    test_random_clients_against_model,
    test_no_history_by_default,
    test_stream,
    test_kernel_keeps_little_for_a_slow_client,
    test_reset_connections,
    test_idle_uses_no_cpu,
    test_many_wildcards_leave_together,
    test_nobody_reads_the_log,
    test_resume_without_history,
    test_alive,
]
LOAD = [test_many_publishers, test_many_to_many]
SMALL_LIMITS = [
    test_unused_topics_are_deleted,
    test_long_history_is_cut,
    test_gap_of_a_deleted_topic,
    test_history_cut_is_a_gap,
    test_many_drops_in_one_broadcast,
]
STORAGE = [
    test_history_after_restart,
    test_last_messages_before_exit,
    test_smaller_history_after_restart,
    test_history_after_crash,
    test_resume_after_restart,
    test_acknowledged_is_saved,
]
STORAGE_FILES = [test_damaged_files, test_directory_errors, test_saving_uses_no_idle_cpu]
SNAPSHOTS = [test_snapshots, test_snapshot_with_new_topics]
FAULTS = [test_one_worker_fails, test_handles_do_not_grow, test_all_workers_fail, test_worker_fails_under_load]

FULL_HISTORY = [test_join_with_full_history, test_resume_a_stream, test_unknown_position]

# server is faster than what python can read, nobody should be dropped in the
# tests that wait for every message
PATIENT = "--client-buffer 100000000"
SMALL_LOG = "--log-size 20000"

# build, server options, tests, descriptor limit of the server
SCENARIOS = [
    ("asan", "--no-workers", BASIC, None),
    ("asan", "--no-workers", MORE, None),
    ("asan", "--workers 4", BASIC, None),
    ("asan", "--workers 4", MORE, None),
    ("tsan", "--workers 4", BASIC[7:] + MORE[:2] + [test_reset_connections], None),
    ("asan", "--workers 2 --max-clients 3", [test_capacity], None),
    ("asan", "--no-workers", [test_no_descriptors_left], 24),
    ("asan", "--workers 2", [test_no_descriptors_left], 24),
    ("asan", "--history 3", [test_last_three_messages, test_join_with_short_history], None),
    (
        "asan",
        "--workers 4 --history 3",
        [test_last_three_messages, test_join_with_short_history],
        None,
    ),
    ("asan", "--history 100000", FULL_HISTORY, None),
    ("tsan", "--workers 4 --history 100000", FULL_HISTORY, None),
    ("asan", "--history 60", [test_resume_with_short_history], None),
    ("asan", "--workers 3 --history 60", [test_resume_with_short_history], None),
    (
        "asan",
        "--workers 2 --history 1000 --idle-topics 5 --client-buffer 100000",
        SMALL_LIMITS,
        None,
    ),
    ("faults", "--workers 3", FAULTS, None),
    ("faults_tsan", "--workers 3 --history 3", [test_all_workers_fail], None),
    ("failing_restart", "--workers 3", [test_all_workers_fail, test_idle_uses_no_cpu], None),
    ("asan", "--no-workers", [test_slow_subscriber_is_dropped], None),
    ("asan", "--workers 3", [test_slow_subscriber_is_dropped], None),
    ("asan", f"--no-workers {PATIENT}", LOAD, None),
    ("asan", f"--workers 3 {PATIENT}", LOAD + [test_busy_topic_does_not_delay_others], None),
    (
        "asan",
        "--workers 3 --mailbox-size 2048",
        [test_slow_subscriber_is_dropped, test_same_order_for_everybody],
        None,
    ),
    ("asan", f"--workers 3 --mailbox-size 2048 {PATIENT}", LOAD, None),
    ("tsan", "--workers 4", [test_many_to_many], None),
    # a quarter of the sends fail with ENOBUFS, nothing can be lost or repeated
    ("no_memory", f"--no-workers {PATIENT}", BASIC + LOAD + [test_idle_uses_no_cpu], None),
    ("no_memory", f"--workers 3 {PATIENT}", BASIC + LOAD + [test_idle_uses_no_cpu], None),
    ("asan", "--no-workers", STORAGE, None),
    ("asan", "--workers 3", STORAGE + STORAGE_FILES, None),
    ("tsan", "--workers 3", STORAGE, None),
    ("asan", f"--no-workers {SMALL_LOG}", SNAPSHOTS + [test_disk_fails_for_a_while], None),
    ("asan", f"--workers 3 {SMALL_LOG}", SNAPSHOTS + [test_history_after_crash], None),
    ("tsan", f"--workers 3 {SMALL_LOG}", SNAPSHOTS, None),
    ("asan", "--workers 2 --log-size 2000 --idle-topics 5", [test_unused_topics_after_restart], None),
    ("asan", "--workers 2 --disk-buffer 3000", [test_slow_disk], None),
]


if WINDOWS:
    # these need ulimit, lsof, chmod or a pipe that does not block
    UNIX_ONLY = [
        test_no_descriptors_left,
        test_kernel_keeps_little_for_a_slow_client,
        test_disk_fails_for_a_while,
        test_nobody_reads_the_log,
    ]
    BUILDS = {name: flags for name, flags in BUILDS.items() if "tsan" not in name}
    # a scenario without tests is not run, numbers of the others do not change
    SCENARIOS = [
        (build, options, [t for t in tests if t not in UNIX_ONLY and build in BUILDS], limit)
        for build, options, tests, limit in SCENARIOS
    ]


def is_slow(scenario):
    build, _, tests, _ = scenario
    return build == "no_memory" or any(t in STORAGE + SNAPSHOTS + FAULTS for t in tests)


def compile_binary(name, flags, sources):
    command = [CC, "-std=gnu99" if WINDOWS else "-std=c99", "-g", "-O1", "-Wall", "-Wextra", "-Werror", "-pthread"]
    command += ["-fno-omit-frame-pointer", "-I", f"{ROOT}/include", *flags, *sources]
    if WINDOWS:
        command += ["-D_WIN32_WINNT=0x0A00", "-D__USE_MINGW_ANSI_STDIO=1", "-static", "-lws2_32"]
        name += ".exe"
    return subprocess.Popen([*command, "-o", f"{OUT}/{name}"])


def run_scenario(number, build, options, tests, fd_limit):
    title = f"{build} {options}" + (f" ulimit={fd_limit}" if fd_limit else "")
    results = []
    began = time.time()
    binary = f"{OUT}/{build}" + (".exe" if WINDOWS else "")
    server = Server(binary, options.split(), FIRST_PORT + number, fd_limit)
    for test in tests:
        try:
            test(server)
            results.append((test.__name__, None))
        except Exception as error:
            results.append((test.__name__, f"{type(error).__name__}: {str(error)[:500]}"))
        # a failed test must not leave its server to the next one
        while Saved.running:
            process = Saved.running.pop().process
            process.kill()
            process.wait()
    problem = server.stop()
    if problem:
        results.append(("server", problem))
    return f"{title}  {time.time() - began:.1f}s", results


def main():
    word = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(OUT, exist_ok=True)

    sources = sorted(glob.glob(f"{ROOT}/src/*.c"))
    compilers = [compile_binary(name, flags, sources) for name, flags in BUILDS.items()]
    # it includes network.c to reach the server from the same process
    others = [s for s in sources if os.path.basename(s) not in ("main.c", "network.c")]
    shutdown = [f"{ROOT}/tests/shutdown.c", *others]
    if not WINDOWS:
        compilers.append(compile_binary("shutdown", ASAN, shutdown))
    if any([compiler.wait() for compiler in compilers]):
        sys.exit("build failed")

    failures = passed = 0
    # most of the time is waiting. the ones that wait more start first, so nothing
    # long is left alone at the end.
    with ProcessPoolExecutor(max_workers=7) as pool:
        futures = []
        # number is also the port, so it does not depend on the order
        ordered = sorted(enumerate(SCENARIOS), key=lambda item: not is_slow(item[1]))
        for number, (build, options, tests, fd_limit) in ordered:
            title = f"{build} {options}"
            chosen = [t for t in tests if word in t.__name__ or word in title]
            if chosen:
                futures.append(
                    pool.submit(run_scenario, number, build, options, chosen, fd_limit)
                )
        for future in futures:
            title, results = future.result()
            print(f"\n{title}")
            for name, error in results:
                print(f"  {'FAIL' if error else 'ok  '} {name}" + (f"\n{error}" if error else ""))
                failures += error is not None
                passed += error is None

    if word in "shutdown" and not WINDOWS:
        result = subprocess.run(
            [f"{OUT}/shutdown", str(FIRST_PORT + 99)], capture_output=True, text=True
        )
        ok = result.returncode == 0
        print(f"\nshutdown\n  {'ok  ' if ok else 'FAIL'} {result.stdout.splitlines()[-1:]}")
        if not ok:
            print(result.stderr[-3000:])
        failures += not ok
        passed += ok

    print(f"\n{passed} passed, {failures} failed")
    sys.exit(1 if failures or not passed else 0)


if __name__ == "__main__":
    main()
