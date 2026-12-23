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

Every line from server starts with one of these:

+OK $(text)
-ERR $(text)
MSG $(topic) $(data)

PUB and SUB simultaneously wont be supported for the first versions.

**Development**

make            debug build with sanitizers, bin/relay
make release    bin/relay-release
make test       needs python3
make bench      throughput by publisher, subscriber and topic counts, with 0, 1, 2, 4 and 8 workers
