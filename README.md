# redis-server-rs

I built a Redis-compatible server in Rust using Tokio. It speaks the Redis
Serialization Protocol (RESP) over TCP, so you can use `redis-cli` to try
strings, lists, transactions, replication, and append-only persistence.

This was my second Rust project. I wanted to get more comfortable with
ownership. The part I enjoyed most was figuring
out how to let clients share a database when one client might be waiting
indefinitely for another to push an item.

I also learned a lot about TCP when sending two commands at a time dropped
throughput from 700,000 to 2,400 GETs per second.
[Here's how I tracked down the 41 ms delay](#the-41-ms-delay).

## Terminal demo

Watch one client block on `BLPOP jobs 0` while another pushes `build` onto
the queue. The waiting client receives the job as soon as it's available.

![Terminal showing a counter increment, two clients exchanging a job, and a local SET and GET benchmark](docs/terminal-demo.gif)

[Watch the 24-second MP4](https://raw.githubusercontent.com/aluciencozy/redis-server-rs/main/docs/terminal-demo.mp4) · [Benchmark methodology and results](#benchmarks)

## Run locally

From the repository root, start the server with stable Rust and Cargo.

```sh
cargo run --release --locked
```

The server listens on `127.0.0.1:6379` by default. In another terminal,
try a few commands with `redis-cli`.

```console
$ redis-cli SET visits 41
OK
$ redis-cli INCR visits
(integer) 42
$ redis-cli GET visits
"42"
```

To see two clients interact, run `redis-cli BLPOP jobs 0` with an empty
list. The zero means the client will wait indefinitely. Run
`redis-cli RPUSH jobs build` in another terminal. The first client gets
the key `jobs` and the item `build`.

## Supported commands

I implemented a subset of Redis. Some commands support fewer options than
their Redis equivalents.

| Area | Commands |
| --- | --- |
| Connection | `PING`, `ECHO` |
| Strings | `SET` with optional `PX`, `GET`, `INCR` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `BLPOP` (one key), `LLEN`, `LRANGE` |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Server and replication | `CONFIG GET`, `INFO replication`, `REPLCONF`, `PSYNC`, `WAIT` |

## How the server works

Each connection runs in its own Tokio task in [main.rs](src/main.rs).
I keep the transaction queue and watched keys in `ClientState` because
they belong to one client. All clients share the database through
`ServerState`.

### Reading requests and sending replies

A TCP read can end halfway through a command or return several at once.
In [resp.rs](src/resp.rs), I keep incoming bytes in a buffer. Each time
the parser finds a complete command, I split off its bytes and leave the
rest for the next call.

I also keep a buffer for replies. If I already have several complete
commands, I can send their replies in order with one socket write.
I flush the buffer when it reaches 16 KiB, before reading more data, and
before a command like `BLPOP` or `WAIT` can block. Otherwise a client that
sends `PING` followed by `BLPOP jobs 0` could wait forever for its `PONG`.

### Sharing the database

[commands.rs](src/commands.rs) checks the arguments and calls the
corresponding operation in [db.rs](src/db.rs). I use one mutex for the
database. Two commands in particular made me think about when to hold it.

- **`EXEC`** checks the watched keys and runs the entire queue under one
  lock. Another client can't change the database halfway through a transaction.
- **`BLPOP`** checks the list and registers a waiting client under the same
  lock. That closes the gap where a push could go unnoticed. I release the
  lock before waiting so another client can actually push an item.

### Keeping writes in order

I keep the original bytes of each command so I can log and replicate
writes without encoding them again. While holding the database lock, I
append the write to the log if persistence is enabled and add it to each
replica's queue. A separate task handles the socket writes for each replica.

## Benchmarks

I compared the release build of redis-server-rs with Valkey 9.2.1 on
localhost. With 50 clients sending one command at a time, my server handled
**711,000 GETs/s**. When each client sent 16 commands at a time, that went
up to **2.55 million GETs/s**. Valkey reached 3.54 million at the same depth.

I ran SET and GET separately with 32-byte values, 1,000 possible keys and
persistence off. Both servers took turns on the same machine. Valkey used
four I/O threads. Each number is the average of two rounds.

| Pipeline depth | Rust SET/s | Valkey SET/s | Rust GET/s | Valkey GET/s |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 707,761 | 737,847 | 711,095 | 746,529 |
| 2 | 1,345,513 | 1,383,486 | 1,359,311 | 1,442,836 |
| 4 | 2,140,628 | 2,157,535 | 2,411,692 | 2,404,658 |
| 8 | 2,129,012 | 2,611,352 | 2,541,690 | 3,192,036 |
| 16 | 2,116,460 | 2,751,659 | 2,546,509 | 3,535,885 |
| 32 | 2,138,110 | 3,018,525 | 2,513,718 | 3,976,835 |
| 64 | 2,114,441 | 3,231,373 | 2,563,203 | 4,336,269 |

### How throughput changes with more clients

I turned off pipelining and increased the number of clients from 1 to 5,000.
Throughput leveled off around 25 clients. By 5,000 clients, both servers
were handling about 400,000 GETs/s.

![GET throughput for redis-server-rs and Valkey from 1 to 5,000 concurrent clients](docs/get-throughput.svg)

<details>
<summary>Concurrent clients and GET latency</summary>

The p99 columns show the average of the two runs' 99th percentile latencies.
Within each run, 99% of GETs finished at or below that run's p99.

| Clients | Rust GET/s | Valkey GET/s | Rust p99 (ms) | Valkey p99 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 124,653 | 117,208 | 0.015 | 0.015 |
| 10 | 637,955 | 635,137 | 0.027 | 0.023 |
| 25 | 708,886 | 744,370 | 0.067 | 0.043 |
| 50 | 711,095 | 746,529 | 0.115 | 0.091 |
| 100 | 711,217 | 757,735 | 0.179 | 0.159 |
| 200 | 700,910 | 739,719 | 0.371 | 0.311 |
| 500 | 681,407 | 733,192 | 0.907 | 0.707 |
| 1,000 | 634,515 | 687,321 | 1.759 | 1.451 |
| 5,000 | 398,444 | 390,686 | 8.115 | 20.071 |

</details>

<details>
<summary>Value sizes from 16 bytes to 64 KiB</summary>

I kept 50 clients and one outstanding request per client. Each SET stored
a value of the size shown below. Each GET read it back.

| Value size | Rust SET/s | Valkey SET/s | Rust GET/s | Valkey GET/s |
| ---: | ---: | ---: | ---: | ---: |
| 16 B | 703,026 | 732,668 | 707,261 | 744,884 |
| 32 B | 707,761 | 737,847 | 711,095 | 746,529 |
| 64 B | 708,560 | 738,781 | 711,504 | 748,101 |
| 256 B | 701,483 | 725,154 | 706,281 | 739,076 |
| 1 KiB | 684,454 | 712,410 | 691,005 | 717,894 |
| 4 KiB | 596,222 | 658,710 | 621,277 | 638,971 |
| 16 KiB | 391,936 | 460,484 | 427,211 | 425,514 |
| 64 KiB | 132,858 | 150,986 | 143,275 | 205,032 |

</details>

<details>
<summary>Cost of append-only persistence</summary>

I repeated the 50-client SET test with the append-only file (AOF) off and
on. I used `--appendfsync no` for both servers, so the operating system
could buffer writes. This measures the cost of appending to a file without
forcing each write to disk.

| Server | SET/s without AOF | SET/s with AOF | Throughput loss |
| --- | ---: | ---: | ---: |
| redis-server-rs | 705,692 | 450,485 | 36.2% |
| Valkey | 737,880 | 732,198 | 0.8% |

My server writes to the file while holding the database lock. That keeps
writes in order, but other clients have to wait for the append to finish.

</details>

<details>
<summary>How to reproduce the comparison</summary>

I ran [valkey-benchmark](https://valkey.io/topics/benchmark/) 9.2.1 and
one server at a time on Linux with an Intel Core i5-12400. I used a fresh
data directory per test, no replicas, and four benchmark threads. I reversed
the order of the tests and servers in round two.

Start one server at a time from the repository root on a free port. Each
command creates a fresh directory on the project filesystem. Remove it
after stopping the server.

```sh
cargo run --release --locked -- --port 6380 --dir "$(mktemp -d "$PWD/benchmark.XXXXXX")" --appendonly no --appendfsync no
```

```sh
valkey-server --bind 127.0.0.1 --port 6380 --dir "$(mktemp -d "$PWD/benchmark.XXXXXX")" --save "" \
    --io-threads 4 --auto-aof-rewrite-percentage 0 --appendonly no --appendfsync no
```

In a second terminal, warm up with one second of SETs, then measure SET
and GET for five seconds each.

```sh
clients=50
bytes=32
depth=1
valkey-benchmark -p 6380 -t set --duration 1 --threads 4 -r 1000 -c "$clients" -d "$bytes" -P "$depth" -q
valkey-benchmark -p 6380 -t set,get --duration 5 --threads 4 -r 1000 -c "$clients" -d "$bytes" -P "$depth" --csv
```

Change one variable at a time to match each table. For 5,000 clients,
check that both processes can open more than 5,000 files. I used a soft
limit of at least 16,384. For the AOF comparison, keep the defaults above,
use `-t set --duration 10` for the measured run, then repeat with
`--appendonly yes` on the server.

The benchmark may warn that it couldn't fetch the server configuration.
I only support a subset of `CONFIG GET`. The server can also log connection
resets when the benchmark closes its clients at the end of a test.

</details>

### The 41 ms delay

I expected [pipelining](https://redis.io/docs/latest/develop/using-commands/pipelining/)
to help because a client can send several commands before waiting for
replies. The first time I tried it, GET throughput dropped from about
700,000 requests per second to 2,400 at a pipeline depth of two.

The clue was that doubling the pipeline depth from there almost exactly
doubled throughput. With 50 clients, I could estimate how long each client
took to finish one batch.

```text
 2 commands × 50 clients /  2,443 GETs per second ≈ 41 ms
16 commands × 50 clients / 19,522 GETs per second ≈ 41 ms
64 commands × 50 clients / 77,941 GETs per second ≈ 41 ms
```

I was writing each reply separately. TCP could hold back a small second
reply until the client acknowledged the first, while the client delayed
that acknowledgment. This matched a [similar 40 ms delay Cloudflare investigated](https://blog.cloudflare.com/reducing-double-spend-latency-from-40-ms-to-less-than-1-ms-on-privacy-proxy/).

I enabled [`TCP_NODELAY`](https://man7.org/linux/man-pages/man7/tcp.7.html)
with one line in the connection handler.

```rust
stream.set_nodelay(true)?;
```

The 41 ms pattern disappeared. In the same 10-second test at depth two,
throughput went from 2,443 to 923,535 GETs/s.

I then tried batching replies in the server. In a separate comparison,
batching improved GET throughput by 33% at depth two and 14% at depth 16.
With one request at a time, GET throughput was about 1% lower.

## Persistence

By default, the server only stores data in memory. To keep a record of
writes across restarts, enable the append-only file (AOF).

```sh
cargo run --release --locked -- --port 6380 --appendonly yes
```

Run `redis-cli -p 6380 SET greeting hello`, stop the server, then restart
it with the same command from the same directory. Run
`redis-cli -p 6380 GET greeting` to read the restored value.

The server stores the manifest and log in `./appendonlydir/` by default.
The manifest tells [aof.rs](src/aof.rs) which file to replay. I reuse the
RESP parser and command handlers for replay and attach the file to the
database afterward. That keeps the server from logging the same commands
again on every restart.

If an append fails, the server keeps serving reads, rejects further writes
and wakes blocked `BLPOP` clients with an error. The command that triggered the error may
already have changed memory and won't reach replicas. Fix the storage
problem and check the AOF for a partial command before restarting.

## Replication

With the default server running, start a replica in a second terminal.
Keep the host and port together in one quoted argument.

```sh
cargo run --release --locked -- --port 6381 --replicaof "127.0.0.1 6379"
```

The replica connects to the primary on port 6379. After the
[handshake](src/replication.rs), the primary sends new writes over that
same connection.

Run `SET` and `WAIT` in the same `redis-cli` session on the primary.
`WAIT 1 1000` gives one replica up to a second to acknowledge this
client's last write.

```console
$ redis-cli
127.0.0.1:6379> SET color blue
OK
127.0.0.1:6379> WAIT 1 1000
(integer) 1
127.0.0.1:6379> exit
$ redis-cli -p 6381 GET color
"blue"
```

## Known limitations

- **Replication** starts with an empty snapshot. Keys that existed before
  the replica connected stay on the primary.
- **Blocking pops** aren't logged or replicated. If you close `redis-cli`
  while `BLPOP jobs 0` is waiting, the server can still take the next item
  from `jobs`. No client gets that item.
- **Recovery** reads one incremental file into memory. Relative expiration
  times restart on replay. The server accepts `--appendfsync` but doesn't
  enforce a disk sync policy.
- **Transactions** can queue an unknown command. At `EXEC`, that command
  returns an error and the other commands can still run.

## Development

These are the same checks I run in [CI](.github/workflows/ci.yml).

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

This project started with the [CodeCrafters Redis challenge](https://codecrafters.io/challenges/redis).
