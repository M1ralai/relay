"""End to end tests, run with `make test`.

Every scenario starts its own server with different options and sanitizers, then
runs a list of tests against it. Pass a word to run only matching scenarios or
tests: python3 tests/relay_test.py wildcard
"""

import glob
import os
import random
import selectors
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
CC = os.environ.get("CC", "clang")
FIRST_PORT = 18100

ASAN = ["-fsanitize=address,undefined"]
TSAN = ["-fsanitize=thread"]

BUILDS = {
    "asan": ASAN,
    "tsan": TSAN,
    "tiny_poll": ASAN + ["-DPOLL_SIZE=4"],
    "small_limits": ASAN + ["-DHISTORY_TOPICS_MAX=5", "-DCLIENT_OUT_MAX=100000"],
    "small_mailbox": ASAN + ["-DMAILBOX_MAX=2048"],
    # server is faster than what python can read, nobody should be dropped in the
    # tests that wait for every message
    "patient": ASAN + ["-DCLIENT_OUT_MAX=100000000"],
    "patient_small_mailbox": ASAN + ["-DCLIENT_OUT_MAX=100000000", "-DMAILBOX_MAX=2048"],
    "faults": ASAN + ["-DRELAY_TEST_FAULTS=1"],
    "faults_tsan": TSAN + ["-DRELAY_TEST_FAULTS=1"],
    "failing_restart": ASAN + ["-DRELAY_TEST_FAULTS=2"],
    # sending is slow there, so clients are allowed to fall behind more
    "no_memory": ASAN + ["-DRELAY_TEST_NO_MEMORY", "-DCLIENT_OUT_MAX=100000000"],
}


# --- client side ---


class Client:
    def __init__(self, server, *commands):
        self.server = server
        self.sock = socket.create_connection(("127.0.0.1", server.port), 5)
        self.sock.settimeout(5)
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
            assert got == expected, f"expected {expected!r}, got {got!r}"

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
            self.sock.settimeout(5)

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
            command, stdout=subprocess.DEVNULL, stderr=stderr or self.log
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
        if os.path.isdir(f"/proc/{pid}/fd"):
            return len(os.listdir(f"/proc/{pid}/fd"))
        out = subprocess.run(["lsof", "-nP", "-p", str(pid)], capture_output=True, text=True)
        return len(out.stdout.splitlines())

    def cpu_seconds(self):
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


def wait_for_fds(server, expected):
    for _ in range(40):
        count = server.fd_count()
        if count == expected:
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
    """small_limits build: history of the last 5 unused topics is kept."""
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
    """small_limits build: newest part is sent, client is not disconnected."""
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

    def publish():
        for _ in range(count):
            publisher.send("SEND " + line)

    def read():
        good.sock.settimeout(60)
        good.expect(*["MSG " + line] * count)

    run_threads([publish, read])
    wait_for_fds(server, before)  # publisher came, slow one is gone
    slow.close()
    server.check_alive()


def test_many_drops_in_one_broadcast(server):
    """small_limits build: some subscribers of the same topic are dropped."""
    subscribers = [server.client("SUB drop") for _ in range(12)]
    slow = {0, 3, 4, 10, 11}
    publisher = server.client("PUB drop")
    padding = "z" * 900

    def publish():
        for i in range(6000):
            publisher.send(f"SEND drop {i} {padding}")
            if i % 10 == 0:
                time.sleep(0.002)

    def read(k):
        subscribers[k].expect(*[f"MSG drop {i} {padding}" for i in range(6000)])

    run_threads([publish] + [lambda k=k: read(k) for k in range(12) if k not in slow])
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
    before = server.fd_count()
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
    """tiny_poll build with 2 workers: 3 clients for each of them."""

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
    before = server.fd_count()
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
    test_alive,
]
LOAD = [test_many_publishers, test_many_to_many]
SMALL_LIMITS = [
    test_unused_topics_are_deleted,
    test_long_history_is_cut,
    test_many_drops_in_one_broadcast,
]
FAULTS = [test_one_worker_fails, test_all_workers_fail, test_worker_fails_under_load]

# build, server options, tests, descriptor limit of the server
SCENARIOS = [
    ("asan", "--no-workers", BASIC, None),
    ("asan", "--no-workers", MORE, None),
    ("asan", "--workers 4", BASIC, None),
    ("asan", "--workers 4", MORE, None),
    ("tsan", "--workers 4", BASIC[7:] + MORE[:2] + [test_reset_connections], None),
    ("tiny_poll", "--workers 2", [test_capacity], None),
    ("asan", "--no-workers", [test_no_descriptors_left], 24),
    ("asan", "--workers 2", [test_no_descriptors_left], 24),
    ("asan", "--history 3", [test_last_three_messages, test_join_with_short_history], None),
    (
        "asan",
        "--workers 4 --history 3",
        [test_last_three_messages, test_join_with_short_history],
        None,
    ),
    ("asan", "--history 100000", [test_join_with_full_history], None),
    ("tsan", "--workers 4 --history 100000", [test_join_with_full_history], None),
    ("small_limits", "--workers 2 --history 1000", SMALL_LIMITS, None),
    ("faults", "--workers 3", FAULTS, None),
    ("faults_tsan", "--workers 3 --history 3", [test_all_workers_fail], None),
    ("failing_restart", "--workers 3", [test_all_workers_fail, test_idle_uses_no_cpu], None),
    ("asan", "--no-workers", [test_slow_subscriber_is_dropped], None),
    ("asan", "--workers 3", [test_slow_subscriber_is_dropped], None),
    ("patient", "--no-workers", LOAD, None),
    ("patient", "--workers 3", LOAD + [test_busy_topic_does_not_delay_others], None),
    (
        "small_mailbox",
        "--workers 3",
        [test_slow_subscriber_is_dropped, test_same_order_for_everybody],
        None,
    ),
    ("patient_small_mailbox", "--workers 3", LOAD, None),
    ("tsan", "--workers 4", [test_many_to_many], None),
    # a quarter of the sends fail with ENOBUFS, nothing can be lost or repeated
    ("no_memory", "--no-workers", BASIC + LOAD + [test_idle_uses_no_cpu], None),
    ("no_memory", "--workers 3", BASIC + LOAD + [test_idle_uses_no_cpu], None),
]


def compile_binary(name, flags, sources):
    command = [CC, "-std=c99", "-g", "-O1", "-Wall", "-Wextra", "-Werror", "-pthread"]
    command += ["-fno-omit-frame-pointer", "-I", f"{ROOT}/include", *flags, *sources]
    return subprocess.Popen([*command, "-o", f"{OUT}/{name}"])


def run_scenario(number, build, options, tests, fd_limit):
    title = f"{build} {options}" + (f" ulimit={fd_limit}" if fd_limit else "")
    results = []
    server = Server(f"{OUT}/{build}", options.split(), FIRST_PORT + number, fd_limit)
    for test in tests:
        try:
            test(server)
            results.append((test.__name__, None))
        except Exception as error:
            results.append((test.__name__, f"{type(error).__name__}: {str(error)[:500]}"))
    problem = server.stop()
    if problem:
        results.append(("server", problem))
    return title, results


def main():
    word = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(OUT, exist_ok=True)

    sources = sorted(glob.glob(f"{ROOT}/src/*.c"))
    compilers = [compile_binary(name, flags, sources) for name, flags in BUILDS.items()]
    # it includes network.c to reach the server from the same process
    others = [s for s in sources if os.path.basename(s) not in ("main.c", "network.c")]
    shutdown = [f"{ROOT}/tests/shutdown.c", *others]
    compilers.append(compile_binary("shutdown", ASAN + ["-DPOLL_SIZE=4"], shutdown))
    if any([compiler.wait() for compiler in compilers]):
        sys.exit("build failed")

    failures = passed = 0
    # more at the same time makes the timing tests unreliable
    with ProcessPoolExecutor(max_workers=4) as pool:
        futures = []
        for number, (build, options, tests, fd_limit) in enumerate(SCENARIOS):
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

    if word in "shutdown":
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
