# clotho

A distributed append-only log in the spirit of Kafka, written in Rust.

Clients append messages to named logs (keys), read them from an offset, and commit the
offsets they have consumed. Every key has one owner node, chosen by rendezvous hashing, so
all nodes agree on it without coordination. A client may talk to any node: the node serves
the keys it owns and forwards the rest to their owners. Forwarded requests are retried with
a stable request id, so the owner executes a write at most once.

## Documentation

- [Messages](docs/messages.md): client requests, replies, errors, and inter-node forwarding.

## Build

```sh
cargo build --release
```

## Testing with Maelstrom

The node is tested with [Maelstrom](https://github.com/jepsen-io/maelstrom), using its
[`kafka` workload](https://github.com/jepsen-io/maelstrom/blob/main/doc/workloads.md#workload-kafka).
Maelstrom runs a cluster of nodes, drives client load, injects faults, and checks the history
for lost, duplicated, or reordered messages.

```sh
# 2 nodes, no faults
./maelstrom test -w kafka --bin path/to/target/release/clotho \
  --node-count 2 --rate 1000 --time-limit 20

# 3 nodes, network partitions
./maelstrom test -w kafka --bin path/to/target/release/clotho \
  --node-count 3 --concurrency 12 --rate 1000 --time-limit 30 --nemesis partition
```

### Results

Runs of the commands above with Maelstrom's default network, which adds no
latency. Both runs passed the checker: no lost, duplicated, or reordered messages.

|                               | 2 nodes, no faults | 3 nodes, partitions |
| ----------------------------- | ------------------ | ------------------- |
| Offered load                  | 1,000 ops/s        | 1,000 ops/s         |
| Successful `send` + `poll`    | 19,449             | 11,543              |
| Availability (successful ops) | 99.97%             | 99.08%              |
| `send` latency, p50 / p99     | 0.16 / 0.46 ms     | 0.21 / 0.67 ms      |
| `poll` latency, p50 / p99     | 0.19 / 0.64 ms     | 0.22 / 0.80 ms      |
| Inter-node messages per op    | 1.27               | 1.62                |

Under partitions, 85 of 5,653 `send`s got an indefinite reply (the owner was unreachable
until the forward deadline of 2 s) and none failed definitely. The slowest operation took
2.0 s, which is that deadline.
