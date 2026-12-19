# redis-server-rs

I implemented a subset of Redis in Rust using Tokio. This was my second Rust
project. I wanted to get more comfortable with ownership and learn how to
share data between clients that can all send commands at the same time.

The server supports strings, lists, transactions, replication, and append-only
persistence. You can use `redis-cli` to interact with it over TCP.

## Run locally

Install stable Rust with Cargo. Start the server from the repository root.

```sh
cargo run --release --locked
```

The server listens on `127.0.0.1:6379` by default. In another terminal, use
`redis-cli` to try a few commands.

```console
$ redis-cli SET visits 41
OK
$ redis-cli INCR visits
(integer) 42
$ redis-cli GET visits
"42"
```

To test `BLPOP`, run `redis-cli BLPOP jobs 0` with an empty list. The first
client waits indefinitely. Run `redis-cli RPUSH jobs build` in another
terminal and the first client will receive the key `jobs` and the item `build`.

## Persistence

By default, the server only stores data in memory. To keep a record of
writes across restarts, enable the append-only file (AOF).

```sh
cargo run --release --locked -- --port 6380 --appendonly yes
```

Run `redis-cli -p 6380 SET greeting hello`, stop the server, then restart it
with the same command from the same directory. Run
`redis-cli -p 6380 GET greeting` to read the restored value.

The server stores the manifest and AOF in `./appendonlydir/` by default.
The manifest tells the server which file to replay on startup.

I reused the same parser and command handlers for replay that I use for
incoming client requests. Since those handlers also append writes to the AOF,
I wait until replay finishes to attach the file to the database. That keeps
the server from logging the same commands again on every restart.

If an append fails, the server keeps serving reads, rejects further writes
and wakes blocked `BLPOP` clients with an error. The failed command has
already changed memory and is not replicated. Fix the storage problem and
check the AOF for a partial command before restarting to resume writes.

## Replication

With the default server running, start a replica in a second terminal.
Keep the host and port together in one quoted argument.

```sh
cargo run --release --locked -- --port 6381 --replicaof "127.0.0.1 6379"
```

The replica connects to the primary on port 6379. Once the handshake is
complete, the primary sends writes back over that same connection. The
replica listens on port 6381 for its own clients.

My implementation sends an empty snapshot during the handshake, so the
replica only receives writes made after it connects. You can test this by
setting a key on the primary and reading it from the replica.

```sh
redis-cli SET color blue
redis-cli -p 6381 GET color
```

## Supported commands

| Area | Commands |
| --- | --- |
| Connection | `PING`, `ECHO` |
| Strings | `SET` with optional `PX`, `GET`, `INCR` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `BLPOP`, `LLEN`, `LRANGE` |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Server and replication | `CONFIG GET`, `INFO replication`, `REPLCONF`, `PSYNC`, `WAIT` |

## How the server handles a command

Each connection runs in its own Tokio task in [main.rs](src/main.rs).
I keep the transaction queue and watched keys in `ClientState` because
they belong to one client. All clients share the same database through
`ServerState`.

### Reading a request

One TCP read can contain part of a command or several commands. In
[resp.rs](src/resp.rs), I keep the bytes in a buffer until the parser
has enough data to return a complete RESP value. The parser also returns
the position where that value ends. Any bytes after that stay in the
buffer for the next request.

### Executing a command

[commands.rs](src/commands.rs) checks the arguments and calls the
corresponding operation in [db.rs](src/db.rs). For example, when you run
`SET visits 41 PX 5000`, the command handler parses the expiration time.
The database stores the value and checks whether it has expired the next
time the key is accessed.

I use one mutex for the database. For `EXEC`, I acquire the lock once and
hold it until all queued commands finish. This prevents another client
from modifying the database halfway through a transaction.

For `BLPOP`, I check the list and register the waiting client while I
still hold the lock. This prevents a push from happening between those
two steps. I then release the lock before waiting so another client can
push an item.

### Logging and replicating writes

I keep the original bytes alongside the parsed command so I can reuse
them for [persistence](src/aof.rs) and [replication](src/replication.rs)
without encoding the command again.

Each replica has its own queue. I add writes to those queues while the
database is still locked so the replicas receive them in the same order
the primary applied them. A separate task for each replica handles the
socket writes.

## Limitations

- The initial replication snapshot is empty. Existing keys stay on the primary.
- If you close `redis-cli` while `BLPOP jobs 0` is waiting, the server can
  still take the next item from `jobs`. No client gets that item.
- Recovery reads one incremental file into memory. Relative expiration times
  restart on replay, and the log does not capture pops performed by `BLPOP`.
- The server accepts `--appendfsync` but does not enforce a disk sync policy.

## Development

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

This project started with the [CodeCrafters Build Your Own Redis challenge](https://codecrafters.io/challenges/redis).
