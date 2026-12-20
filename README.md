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

With 50 clients on localhost, the server handled about **699,000 GETs/s**
with one request at a time per client and **2.66 million GETs/s** with
16 requests at a time. I measured SET and GET separately.

| Commands per pipeline | SET/s | GET/s |
| ---: | ---: | ---: |
| 1 | 682,153 | 698,513 |
| 2 | 1,322,666 | 1,348,475 |
| 16 | 2,185,761 | 2,664,915 |
| 64 | 2,168,429 | 2,660,695 |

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

<details>
<summary>How to reproduce the benchmark table</summary>

I ran the release build and [valkey-benchmark](https://valkey.io/topics/benchmark/)
9.2.1 on the same Linux machine with an Intel Core i5-12400. I used four
benchmark threads, 50 clients, 32-byte values, 1,000 possible keys, and
no persistence or replicas.

Start the server with the default settings. Each round below warms up
with one second of SETs, then runs SET and GET for five seconds each.
The table shows the average requests per second across two rounds.

```sh
for round in 1 2; do
    for depth in 1 2 16 64; do
        echo "Round $round, pipeline depth $depth"
        valkey-benchmark -t set --duration 1 --threads 4 -c 50 -d 32 -r 1000 -P "$depth" -q
        valkey-benchmark -t set,get --duration 5 --threads 4 -c 50 -d 32 -r 1000 -P "$depth" --csv
    done
done
```

The benchmark may warn that it couldn't fetch the server configuration.
I only support a subset of `CONFIG GET`. The server can also log connection
resets when the benchmark closes its clients at the end of a test.

</details>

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
