use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use thiserror::Error;
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::db::{Database, DatabaseError, ListEnd};
use crate::resp::{Frame, RespValue};

use crate::{
    ServerState,
    config::{AppendFSync, Config},
    replication,
};

#[cfg(test)]
mod tests;

#[derive(Debug, Error, PartialEq, Eq)]
pub(super) enum CommandError {
    #[error("ERR wrong number of arguments")]
    WrongNumberOfArguments,

    #[error("ERR unsupported command")]
    UnsupportedCommand,

    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,

    #[error("ERR invalid UTF-8")]
    InvalidUtf8,

    #[error("ERR value is not an integer or out of range")]
    InvalidInteger,

    #[error("ERR invalid expire time in 'set' command")]
    InvalidExpireTime,

    #[error("ERR blocking response channel closed")]
    ChannelClosed,

    #[error("ERR invalid timeout given")]
    InvalidTimeout,

    #[error("ERR EXEC without MULTI")]
    ExecWithoutMulti,

    #[error("ERR DISCARD without MULTI")]
    DiscardWithoutMulti,

    #[error("ERR WATCH inside MULTI is not allowed")]
    WatchInsideMulti,

    #[error("ERR failed to write to append-only file")]
    AofWriteFailed,

    #[error(transparent)]
    Database(#[from] DatabaseError),
}

impl CommandError {
    pub(super) fn into_reply(self) -> RespValue {
        RespValue::Error(self.to_string().into_bytes())
    }
}

pub(crate) struct Command {
    name: Vec<u8>,
    args: CommandArgs,
    raw: Bytes,
}

impl Command {
    fn is_write(&self) -> bool {
        match &self.name {
            c if c.eq_ignore_ascii_case(b"INCR") => true,
            c if c.eq_ignore_ascii_case(b"LPOP") => true,
            c if c.eq_ignore_ascii_case(b"LPUSH") => true,
            c if c.eq_ignore_ascii_case(b"RPUSH") => true,
            c if c.eq_ignore_ascii_case(b"SET") => true,
            _ => false,
        }
    }
}

type CommandArgs = std::vec::IntoIter<RespValue>;

type Transaction = Option<Vec<Command>>;

type WatchedKeys = HashSet<Vec<u8>>;

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(0);

pub(super) struct ClientState {
    id: u64,
    transaction: Transaction,
    watched_keys: WatchedKeys,
    dirty: Arc<AtomicBool>,
    // This is where the master's offset was right after this client's last write.
    // If another client writes, the master moves ahead. That's fine. WAIT only
    // needs to know if the replicas got this client's writes.
    last_write_offset: u64,
}

impl ClientState {
    pub(super) fn new() -> Self {
        Self {
            id: NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            transaction: None,
            watched_keys: HashSet::new(),
            dirty: Arc::new(AtomicBool::new(false)),
            last_write_offset: 0,
        }
    }
}

pub(super) enum CommandResponse {
    Reply(RespValue),
    FullResync(RespValue),
    ReplicationAck(RespValue),
}

pub(super) async fn command_reply(
    frame: Frame,
    state: &ServerState,
    client: &mut ClientState,
) -> Result<CommandResponse, CommandError> {
    use CommandResponse::{FullResync, Reply};

    let command = parse_command(frame)?;

    if command.name.eq_ignore_ascii_case(b"EXEC") {
        return exec(command.args, state, client).map(Reply);
    }

    if command.name.eq_ignore_ascii_case(b"MULTI") {
        return multi(command.args, &mut client.transaction).map(Reply);
    }

    if command.name.eq_ignore_ascii_case(b"DISCARD") {
        return discard(command.args, &mut state.db.lock().unwrap(), client).map(Reply);
    }

    if command.name.eq_ignore_ascii_case(b"WATCH") {
        return watch(command.args, &state.db, client).map(Reply);
    }

    // Keep the original bytes with each queued command. EXEC needs them
    // to send successful writes to the replicas in order.
    if let Some(queue) = client.transaction.as_mut() {
        queue.push(command);

        return Ok(Reply(RespValue::SimpleString(b"QUEUED".to_vec())));
    }

    if command.name.eq_ignore_ascii_case(b"REPLCONF") {
        return replconf(command.args, state);
    }

    if command.name.eq_ignore_ascii_case(b"PSYNC") {
        return psync(command.args, state).map(FullResync);
    }

    if command.name.eq_ignore_ascii_case(b"UNWATCH") {
        return unwatch(command.args, &mut state.db.lock().unwrap(), client).map(Reply);
    }

    execute_command(command, state, client).await.map(Reply)
}

fn parse_command(frame: Frame) -> Result<Command, CommandError> {
    let Frame { value, raw } = frame;

    let RespValue::Array(items) = value else {
        return Err(CommandError::UnsupportedCommand);
    };

    let mut args = items.into_iter();

    let Some(RespValue::BulkString(name)) = args.next() else {
        return Err(CommandError::UnsupportedCommand);
    };

    Ok(Command { name, args, raw })
}

pub(super) fn may_block(frame: &Frame) -> bool {
    let RespValue::Array(items) = &frame.value else {
        return false;
    };
    let Some(RespValue::BulkString(name)) = items.first() else {
        return false;
    };
    name.eq_ignore_ascii_case(b"BLPOP") || name.eq_ignore_ascii_case(b"WAIT")
}

async fn execute_command(
    command: Command,
    state: &ServerState,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    // BLPOP and WAIT can pause this task. Other clients must still be able
    // to change the database while this task waits.
    if command.name.eq_ignore_ascii_case(b"BLPOP") {
        return blpop(command.args, &state.db).await;
    }

    if command.name.eq_ignore_ascii_case(b"WAIT") {
        return wait(command.args, state, client.last_write_offset).await;
    }

    let mut db = state.db.lock().unwrap();

    let reply = dispatch_command(command, state, &mut db, client);
    db.flush_pending_waiters();

    reply
}

fn dispatch_command(
    command: Command,
    state: &ServerState,
    db: &mut Database,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    let is_write = command.is_write();

    // BLPOP inside EXEC can remove an item even though it isn't logged.
    if db.aof_write_failed() && (is_write || command.name.eq_ignore_ascii_case(b"BLPOP")) {
        return Err(CommandError::AofWriteFailed);
    }

    let Command { name, args, raw } = command;

    let reply = apply_command(&name, args, state, db)?;

    if is_write {
        db.write_to_aof(&raw).map_err(|error| {
            eprintln!("Failed to append command to AOF: {error}");
            CommandError::AofWriteFailed
        })?;

        // If this is a master server.
        if state.config.replicaof.is_none() {
            // Queue the write while we still hold the database lock. This keeps
            // the order of writes the same on the master and its replicas.
            client.last_write_offset = replication::propagate(state, raw);
        }
    }

    Ok(reply)
}

// Replay only the writes we log. Running the full dispatcher here would
// send old commands to replicas and advance the replication offset.
pub(super) fn replay_write(frame: Frame, state: &ServerState) -> Result<(), CommandError> {
    let command = parse_command(frame)?;
    if !command.is_write() {
        return Err(CommandError::UnsupportedCommand);
    }

    let mut db = state.db.lock().unwrap();
    apply_command(&command.name, command.args, state, &mut db)?;
    Ok(())
}

fn apply_command(
    name: &[u8],
    args: CommandArgs,
    state: &ServerState,
    db: &mut Database,
) -> Result<RespValue, CommandError> {
    match name {
        c if c.eq_ignore_ascii_case(b"CONFIG") => config(args, &state.config),
        c if c.eq_ignore_ascii_case(b"INFO") => info(args, state),
        c if c.eq_ignore_ascii_case(b"UNWATCH") => unwatch_in_transaction(args),
        c if c.eq_ignore_ascii_case(b"INCR") => incr(args, db),
        c if c.eq_ignore_ascii_case(b"BLPOP") => blpop_nowait(args, db),
        c if c.eq_ignore_ascii_case(b"LPOP") => lpop(args, db),
        c if c.eq_ignore_ascii_case(b"LLEN") => llen(args, db),
        c if c.eq_ignore_ascii_case(b"LPUSH") => push_list(args, db, ListEnd::Front),
        c if c.eq_ignore_ascii_case(b"LRANGE") => lrange(args, db),
        c if c.eq_ignore_ascii_case(b"RPUSH") => push_list(args, db, ListEnd::Back),
        c if c.eq_ignore_ascii_case(b"SET") => set(args, db),
        c if c.eq_ignore_ascii_case(b"GET") => get(args, db),
        c if c.eq_ignore_ascii_case(b"ECHO") => echo(args),
        c if c.eq_ignore_ascii_case(b"PING") => ping(args),
        _ => Err(CommandError::UnsupportedCommand),
    }
}

fn config(mut args: CommandArgs, config: &Config) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(subcommand)), Some(RespValue::BulkString(key)), None) =
        (args.next(), args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    if !subcommand.eq_ignore_ascii_case(b"GET") {
        return Err(CommandError::UnsupportedCommand);
    }

    let (name, value) = match key.to_ascii_lowercase().as_slice() {
        b"dir" => ("dir", config.dir.as_os_str().as_encoded_bytes().to_vec()),
        b"appenddirname" => (
            "appenddirname",
            config.appenddirname.as_os_str().as_encoded_bytes().to_vec(),
        ),
        b"appendfilename" => (
            "appendfilename",
            config.appendfilename.as_encoded_bytes().to_vec(),
        ),
        b"appendonly" => {
            let value = if config.appendonly { "yes" } else { "no" };
            ("appendonly", value.as_bytes().to_vec())
        }
        b"appendfsync" => {
            let value = match config.appendfsync {
                AppendFSync::Always => "always",
                AppendFSync::EverySec => "everysec",
                AppendFSync::No => "no",
            };
            ("appendfsync", value.as_bytes().to_vec())
        }
        b"port" => ("port", config.port.to_string().into_bytes()),
        b"replicaof" => {
            let value = match &config.replicaof {
                Some(master) => format!("{} {}", master.host, master.port),
                None => String::new(),
            };
            ("replicaof", value.into_bytes())
        }
        _ => return Ok(RespValue::Array(Vec::new())),
    };

    Ok(RespValue::Array(vec![
        RespValue::BulkString(name.as_bytes().to_vec()),
        RespValue::BulkString(value),
    ]))
}

async fn wait(
    args: CommandArgs,
    state: &ServerState,
    target_offset: u64,
) -> Result<RespValue, CommandError> {
    let (count, duration) = parse_wait_args(args)?;
    let getack = Bytes::from_static(b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n");

    // If we restarted the timer after every ACK, WAIT could take longer
    // than the client asked for.
    let deadline = duration.map(|duration| tokio::time::Instant::now() + duration);

    {
        let replication = state.replication.lock().unwrap();

        let acknowledged = replication.acknowledged_count(target_offset);

        if acknowledged >= count {
            return Ok(RespValue::Integer(acknowledged as i64));
        }
    }

    // GETACK adds bytes to the replication stream. Keep the client's
    // target at the end of its last write.
    replication::propagate(state, getack);

    loop {
        // What if an ACK comes in right after we check the count? Create the
        // future first so we still get that notification when we call await.
        let notified = state.replication_notify.notified();

        let acknowledged = state
            .replication
            .lock()
            .unwrap()
            .acknowledged_count(target_offset);

        if acknowledged >= count {
            return Ok(RespValue::Integer(acknowledged as i64));
        }

        match deadline {
            Some(deadline) => {
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    let acknowledged = state
                        .replication
                        .lock()
                        .unwrap()
                        .acknowledged_count(target_offset);

                    return Ok(RespValue::Integer(acknowledged as i64));
                }
            }
            None => notified.await,
        }
    }
}

fn psync(_args: CommandArgs, state: &ServerState) -> Result<RespValue, CommandError> {
    // TODO: Check the PSYNC arguments before starting a full sync.
    let replication_info = state.replication.lock().unwrap();

    let info = format!(
        "FULLRESYNC {} {}",
        replication_info.replication_id, replication_info.offset
    )
    .into_bytes();

    Ok(RespValue::SimpleString(info))
}

fn replconf(args: CommandArgs, state: &ServerState) -> Result<CommandResponse, CommandError> {
    if let [
        RespValue::BulkString(subcommand),
        RespValue::BulkString(arg),
    ] = args.as_slice()
        && subcommand.eq_ignore_ascii_case(b"GETACK")
        && arg == b"*"
    {
        let offset = state.replication.lock().unwrap().offset;

        return Ok(CommandResponse::ReplicationAck(RespValue::Array(vec![
            RespValue::BulkString(b"REPLCONF".to_vec()),
            RespValue::BulkString(b"ACK".to_vec()),
            RespValue::BulkString(offset.to_string().into_bytes()),
        ])));
    }

    Ok(CommandResponse::Reply(RespValue::SimpleString(
        b"OK".to_vec(),
    )))
}

fn info(args: CommandArgs, state: &ServerState) -> Result<RespValue, CommandError> {
    if args.as_slice().is_empty() {
        // TODO: Handle INFO without section names.
        return Err(CommandError::WrongNumberOfArguments);
    }

    let mut replication_requested = false;

    for arg in args {
        let RespValue::BulkString(section) = arg else {
            return Err(CommandError::WrongType);
        };

        replication_requested |= section.eq_ignore_ascii_case(b"replication");
    }

    if replication_requested {
        match &state.config.replicaof {
            Some(_) => Ok(RespValue::BulkString(b"role:slave".to_vec())),
            None => {
                let replication_info = state.replication.lock().unwrap();

                let info = format!(
                    "role:master\r\nmaster_repl_offset:{}\r\nmaster_replid:{}",
                    replication_info.offset, replication_info.replication_id
                )
                .into_bytes();

                Ok(RespValue::BulkString(info))
            }
        }
    } else {
        Err(CommandError::UnsupportedCommand)
    }
}

pub(crate) fn clear_watch_state(db: &mut Database, client: &mut ClientState) {
    for key in &client.watched_keys {
        db.unregister_watcher(key, client.id);
    }

    client.watched_keys.clear();

    client.dirty.store(false, Ordering::Relaxed);
}

// EXEC clears the watches before it runs queued commands. A queued
// UNWATCH only needs to check its arguments and return OK.
fn unwatch_in_transaction(mut args: CommandArgs) -> Result<RespValue, CommandError> {
    let None = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn unwatch(
    mut args: CommandArgs,
    db: &mut Database,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    let None = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    clear_watch_state(db, client);

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn watch(
    mut args: CommandArgs,
    store: &Mutex<Database>,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    let Some(RespValue::BulkString(key)) = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    if client.transaction.is_some() {
        return Err(CommandError::WatchInsideMulti);
    };

    let mut keys = vec![key];
    for arg in args {
        let RespValue::BulkString(key) = arg else {
            return Err(CommandError::WrongNumberOfArguments);
        };

        keys.push(key);
    }

    let mut db = store.lock().unwrap();
    for key in keys {
        db.remove_if_expired(&key);
        client.watched_keys.insert(key.clone());

        let dirty = Arc::clone(&client.dirty);
        db.register_watcher(key, client.id, dirty);
    }

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn discard(
    mut args: CommandArgs,
    db: &mut Database,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    let None = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    if client.transaction.is_none() {
        return Err(CommandError::DiscardWithoutMulti);
    };

    client.transaction = None;
    clear_watch_state(db, client);

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn exec(
    mut args: CommandArgs,
    state: &ServerState,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    if args.next().is_some() {
        return Err(CommandError::WrongNumberOfArguments);
    }

    let Some(queue) = client.transaction.take() else {
        return Err(CommandError::ExecWithoutMulti);
    };

    let mut replies = Vec::with_capacity(queue.len());

    // Hold one lock from the WATCH check through the last queued command.
    // This prevents another client from changing the data between commands.
    let mut db = state.db.lock().unwrap();

    // A watched key can expire even if no client reads it before EXEC.
    for key in &client.watched_keys {
        db.remove_if_expired(key);
    }

    let dirty = client.dirty.load(Ordering::Relaxed);

    clear_watch_state(&mut db, client);

    if dirty {
        return Ok(RespValue::NullArray);
    }

    for command in queue {
        let reply = match dispatch_command(command, state, &mut db, client) {
            Ok(reply) => reply,
            Err(error) => error.into_reply(),
        };

        replies.push(reply);
    }

    db.flush_pending_waiters();

    Ok(RespValue::Array(replies))
}

fn multi(mut args: CommandArgs, transaction: &mut Transaction) -> Result<RespValue, CommandError> {
    let None = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    if transaction.is_some() {
        // TODO: Return a specific error for a second MULTI in the same transaction.
        return Err(CommandError::UnsupportedCommand);
    };

    *transaction = Some(Vec::new());

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn incr(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(key)), None) = (args.next(), args.next()) else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let value = db.incr(&key)?;

    Ok(RespValue::Integer(value))
}

fn parse_wait_args(mut args: CommandArgs) -> Result<(usize, Option<Duration>), CommandError> {
    let (Some(RespValue::BulkString(count)), Some(RespValue::BulkString(millis)), None) =
        (args.next(), args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let count = std::str::from_utf8(&count)
        .map_err(|_| CommandError::InvalidUtf8)?
        .parse::<usize>()
        .map_err(|_| CommandError::InvalidInteger)?;
    let millis = std::str::from_utf8(&millis)
        .map_err(|_| CommandError::InvalidUtf8)?
        .parse::<u64>()
        .map_err(|_| CommandError::InvalidTimeout)?;

    let duration = (millis != 0).then(|| Duration::from_millis(millis));
    Ok((count, duration))
}

fn parse_blpop_args(mut args: CommandArgs) -> Result<(Vec<u8>, Option<Duration>), CommandError> {
    let (Some(RespValue::BulkString(key)), Some(RespValue::BulkString(seconds)), None) =
        (args.next(), args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let seconds = std::str::from_utf8(&seconds)
        .map_err(|_| CommandError::InvalidUtf8)?
        .parse::<f64>()
        .map_err(|_| CommandError::InvalidTimeout)?;

    let duration = if seconds == 0.0 {
        None
    } else {
        Some(Duration::try_from_secs_f64(seconds).map_err(|_| CommandError::InvalidTimeout)?)
    };

    Ok((key, duration))
}

// EXEC holds the database lock. If BLPOP waited here, how would another
// client get the lock to push an item?
fn blpop_nowait(args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (key, _) = parse_blpop_args(args)?;

    if let Some(mut items) = db.pop_front(&key, 1)?
        && let Some(item) = items.pop()
    {
        return Ok(RespValue::Array(vec![
            RespValue::BulkString(key),
            RespValue::BulkString(item),
        ]));
    }

    Ok(RespValue::NullArray)
}

async fn blpop(args: CommandArgs, store: &Mutex<Database>) -> Result<RespValue, CommandError> {
    let (key, duration) = parse_blpop_args(args)?;

    let mut receiver = {
        // Check the list and register the waiter under the same lock. Otherwise,
        // a push could arrive between these steps and leave the client waiting.
        let mut db = store.lock().unwrap();

        if db.aof_write_failed() {
            return Err(CommandError::AofWriteFailed);
        }

        if let Some(mut items) = db.pop_front(&key, 1)?
            && let Some(item) = items.pop()
        {
            return Ok(RespValue::Array(vec![
                RespValue::BulkString(key),
                RespValue::BulkString(item),
            ]));
        }

        // The next push can send an item to this client through the channel.
        let (tx, rx) = oneshot::channel();

        db.register_waiter(key.clone(), tx);

        rx
    };

    // The lock is now free. Another client can push an item while we wait.
    // A timeout returns a null array. A closed channel returns an error.
    let closed = |_| {
        if store.lock().unwrap().aof_write_failed() {
            CommandError::AofWriteFailed
        } else {
            CommandError::ChannelClosed
        }
    };

    let item = match duration {
        Some(duration) => match timeout(duration, &mut receiver).await {
            // Received an item or channel closed before timeout expired
            Ok(result) => result.map_err(closed)?,
            // Timeout expired
            Err(_) => {
                // A push can send an item just as BLPOP times out. Take the lock and
                // close the receiver so no more sends can succeed. Then check if we
                // already got the item.
                let mut db = store.lock().unwrap();

                receiver.close();
                db.prune_closed_waiters(&key);

                match receiver.try_recv() {
                    Ok(item) => item,
                    Err(_) => return Ok(RespValue::NullArray),
                }
            }
        },
        None => receiver.await.map_err(closed)?,
    };

    Ok(RespValue::Array(vec![
        RespValue::BulkString(key),
        RespValue::BulkString(item),
    ]))
}

fn lpop(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let Some(RespValue::BulkString(key)) = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let count = match (args.next(), args.next()) {
        (None, None) => None,
        (Some(RespValue::BulkString(count)), None) => {
            let Ok(count_text) = std::str::from_utf8(&count) else {
                return Err(CommandError::InvalidUtf8);
            };
            let Ok(count) = count_text.parse::<usize>() else {
                return Err(CommandError::InvalidInteger);
            };
            Some(count)
        }
        _ => return Err(CommandError::WrongNumberOfArguments),
    };

    let Some(mut items) = db.pop_front(&key, count.unwrap_or(1))? else {
        return if count.is_some() {
            Ok(RespValue::NullArray)
        } else {
            Ok(RespValue::NullBulkString)
        };
    };

    let reply = if count.is_some() {
        RespValue::Array(items.into_iter().map(RespValue::BulkString).collect())
    } else {
        match items.pop() {
            Some(item) => RespValue::BulkString(item),
            None => RespValue::NullBulkString,
        }
    };

    Ok(reply)
}

fn llen(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(key)), None) = (args.next(), args.next()) else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let len = db.list_len(&key)?;
    Ok(RespValue::Integer(len as i64))
}

fn push_list(
    mut args: CommandArgs,
    db: &mut Database,
    end: ListEnd,
) -> Result<RespValue, CommandError> {
    let Some(RespValue::BulkString(key)) = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let mut items = Vec::new();
    for arg in args {
        let RespValue::BulkString(value) = arg else {
            return Err(CommandError::WrongNumberOfArguments);
        };
        items.push(value);
    }

    if items.is_empty() {
        return Err(CommandError::WrongNumberOfArguments);
    }

    let len = db.push_list(key.clone(), items, end)?;

    Ok(RespValue::Integer(len as i64))
}

fn lrange(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (
        Some(RespValue::BulkString(list_key)),
        Some(RespValue::BulkString(start)),
        Some(RespValue::BulkString(stop)),
        None,
    ) = (args.next(), args.next(), args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let (Ok(start_str), Ok(stop_str)) = (std::str::from_utf8(&start), std::str::from_utf8(&stop))
    else {
        return Err(CommandError::InvalidUtf8);
    };

    let (Ok(start), Ok(stop)) = (start_str.parse::<isize>(), stop_str.parse::<isize>()) else {
        return Err(CommandError::InvalidInteger);
    };

    let items = db.list_range(&list_key, start, stop)?;
    Ok(RespValue::Array(
        items.into_iter().map(RespValue::BulkString).collect(),
    ))
}

fn set(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(key)), Some(RespValue::BulkString(value))) =
        (args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let expiry_bytes = match args.next() {
        None => None,
        Some(RespValue::BulkString(option)) if option.eq_ignore_ascii_case(b"PX") => {
            let (Some(RespValue::BulkString(millis)), None) = (args.next(), args.next()) else {
                return Err(CommandError::WrongNumberOfArguments);
            };
            Some(millis)
        }
        _ => return Err(CommandError::WrongNumberOfArguments),
    };

    let expires_at = match expiry_bytes {
        None => None,
        Some(bytes) => {
            let deadline = std::str::from_utf8(&bytes)
                .ok()
                .and_then(|text| text.parse::<u64>().ok())
                .filter(|&millis| millis > 0)
                .and_then(|millis| Instant::now().checked_add(Duration::from_millis(millis)));

            let Some(deadline) = deadline else {
                return Err(CommandError::InvalidExpireTime);
            };

            Some(deadline)
        }
    };

    db.set_string(key, value, expires_at);

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn get(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(key)), None) = (args.next(), args.next()) else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let value = db.get_string(&key)?;
    Ok(match value {
        Some(bytes) => RespValue::BulkString(bytes),
        None => RespValue::NullBulkString,
    })
}

fn echo(mut args: CommandArgs) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(argument)), None) = (args.next(), args.next()) else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    Ok(RespValue::BulkString(argument))
}

fn ping(mut args: CommandArgs) -> Result<RespValue, CommandError> {
    if args.next().is_none() {
        Ok(RespValue::SimpleString(b"PONG".to_vec()))
    } else {
        Err(CommandError::WrongNumberOfArguments)
    }
}
