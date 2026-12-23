**PUB SUB Connection**

This project is based on redis like tcp connection and mqtt broker type topic based db. Why i choose that subject? Cus i just used mqtt broket for my iot project in school so im trying to implement bsaic version of it with pure c and syscalls of unix. Why? Idk just for the curiosity in my mind. Whats our goal to determine success?

1. Fully implementing PUB SUB to a topic
2. Fully implementing wildcard support to a topic
3. Fully implementing giving data that come befor subscribing

BASIC TCP CONNECTION IS ENOUGH FOR START

Commands will seems like:

PUB $(topic) after acknowledgement of publishing
SEND $(topic) $(data)


SUB $(topic) after acknowledgement of subscribing
data will come after that

Both can be used for more than one topic in the same connection.

SUB also accepts wildcards. `+` is exactly one level, `#` is the rest and must be the last level:

SUB home/+/temperature
SUB home/#

With `--history N` server keeps the last N messages of every topic and a new subscriber gets them right after the acknowledgement. It is only in memory and disabled by default.

With `--data directory` history is also saved to disk and loaded again when server starts:

bin/relay-release --history 100 --data relay-data

Publishing does not wait for the disk. SIGTERM and ctrl-c save everything before exit. If server crashes, the last few milliseconds can be lost, and if power is lost, about the last second. If disk is full or too slow, publishing continues and disk catches up later. Only one server can use a directory.

Every line from server starts with one of these:

+OK $(text)
-ERR $(text)
MSG $(topic) $(data)

**Sequence numbers and acknowledgements**

A client that sends `SEQ` before anything else gets a number with every message, it only grows and is the same for everybody:

SEQ
SUB home/kitchen

+OK 1766500000000000000 complete
MSG 1766500000000000001 home/kitchen $(data)

After a reconnect it can continue from the last number it has:

SUB home/kitchen FROM 1766500000000000001

The answer is `+OK $(number) complete`, or `gap` instead of `complete` when some messages after that number are lost or could be lost. `FROM 0` is the whole history.

`SYNC $(token)` is answered with `+OK $(token)` after everything before it is handled, so a publisher knows what the server has. It can be sent by anybody.

PUB and SUB simultaneously wont be supported for the first versions.

**Development**

make            debug build with sanitizers, bin/relay
make release    bin/relay-release
make test       tests of the server, needs python3
make go-test    tests of the go package
make bench      throughput by publisher, subscriber and topic counts, with 0, 1, 2, 4 and 8 workers
