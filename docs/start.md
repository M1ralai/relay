**PUB SUB Connection**

This project is based on redis like tcp connection and mqtt broker type topic based db. Why i choose that subject? Cus i just used mqtt broket for my iot project in school so im trying to implement bsaic version of it with pure c and syscalls of unix. Why? Idk just for the curiosity in my mind. Whats our goal to determine success?

1. Fully implementing PUB SUB to a topic
2. Fully implementing wildcard support to a topic
3. Fully implementing giving data that come befor subscribing

BASIC TCP CONNECTION IS ENOUGH FOR START

Commands will seems like:

PUB $(topic) after acknowledgement of publishing
SEND $(data)


SUB $(topic) after acknowledgement of subscribing
data will come after that

PUB and SUB simultaneously wont be supported for the first versions.
